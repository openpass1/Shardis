//! One sanitized measurement per HTTP request, including redirects.
use std::time::{Duration, Instant};

use image::ImageFormat;
use reqwest::{Response, StatusCode};
use tokio::time::timeout;

use super::super::content_type;
use super::{Failure, Provider, media};

// An active transfer can use the longer HTTP timeout. Do not let a body
// which has stopped arriving consume the entire budget for smaller sizes.
const BODY_IDLE: Duration = Duration::from_secs(6);
// The original can stall after its headers for longer than the old nine
// second request limit. Leave room for a smaller image within the chain.
const FANART_ORIGINAL_IDLE: Duration = Duration::from_secs(12);

pub(super) struct Request {
    provider: &'static str,
    stage: &'static str,
    started: Instant,
    status: Option<u16>,
    code: &'static str,
    data: media::PosterRequest,
}

impl Request {
    pub(super) fn new(provider: Provider, stage: &'static str) -> Self {
        Self {
            provider: provider.tag(),
            stage,
            started: Instant::now(),
            status: None,
            code: "cancelled",
            data: media::PosterRequest::default(),
        }
    }

    pub(super) fn headers(&mut self, response: &Response) {
        self.status = Some(response.status().as_u16());
        self.data.content_length = response.content_length();
    }

    pub(super) fn finish(&mut self, code: &'static str, pause: Option<Duration>) {
        self.code = code;
        self.data.pause_ms = pause.map(|d| d.as_millis());
    }

    pub(super) async fn image(
        &mut self,
        mut response: Response,
        remaining: &mut usize,
    ) -> Result<Vec<u8>, Failure> {
        if response.status() != StatusCode::OK {
            return Err(Failure::Http(response.status().as_u16()));
        }
        let format = match content_type(&response).to_ascii_lowercase().as_str() {
            "image/jpeg" | "image/jpg" => Some(ImageFormat::Jpeg),
            "image/png" => Some(ImageFormat::Png),
            "image/webp" => Some(ImageFormat::WebP),
            "application/octet-stream" => None,
            _ => return Err(Failure::Format),
        };
        let declared = self.data.content_length;
        if declared.is_some_and(|n| n > *remaining as u64) {
            return Err(Failure::Size);
        }
        let idle = if self.stage == "fanart" {
            FANART_ORIGINAL_IDLE
        } else {
            BODY_IDLE
        };
        let mut bytes = Vec::new();
        loop {
            let chunk = match timeout(idle, response.chunk()).await {
                Err(_) => return Err(Failure::BodyTimeout),
                Ok(Err(err)) if err.is_timeout() => return Err(Failure::BodyTimeout),
                Ok(Err(_)) => return Err(Failure::BodyInterrupted),
                Ok(Ok(None)) => break,
                Ok(Ok(Some(chunk))) => chunk,
            };
            self.data.bytes_read += chunk.len() as u64;
            if chunk.len() > *remaining {
                *remaining = 0;
                return Err(Failure::Size);
            }
            *remaining -= chunk.len();
            bytes.extend_from_slice(&chunk);
        }
        if declared.is_some_and(|n| n != self.data.bytes_read) {
            return Err(Failure::BodyInterrupted);
        }
        // Check the header while another rendition is still available.
        // The cache performs the full bounded decode on a blocking thread.
        let detected = image::guess_format(&bytes).map_err(|_| Failure::Format)?;
        if !matches!(
            detected,
            ImageFormat::Jpeg | ImageFormat::Png | ImageFormat::WebP
        ) || format.is_some_and(|expected| expected != detected)
        {
            return Err(Failure::Format);
        }
        let (width, height) =
            image::ImageReader::with_format(std::io::Cursor::new(&bytes), detected)
                .into_dimensions()
                .map_err(|_| Failure::Format)?;
        if !(1..=2048).contains(&width) || !(1..=2048).contains(&height) {
            return Err(Failure::Dimensions);
        }
        Ok(bytes)
    }
}

// Also retain the byte count if an outer timeout or cancellation drops
// the future before the next response chunk arrives.
impl Drop for Request {
    fn drop(&mut self) {
        self.data.duration_ms = self.started.elapsed().as_millis();
        media::poster_request(
            self.provider,
            self.stage,
            self.code,
            self.status,
            std::mem::take(&mut self.data),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::tests::poster_response;
    use super::*;

    #[tokio::test]
    async fn a_short_body_records_the_http_status_and_actual_byte_count() {
        let response = poster_response("200 OK\r\nContent-Type: image/jpeg", b"short")
            .await
            .unwrap();
        let mut request = Request::new(Provider::Fanart, "fanart");
        request.headers(&response);
        // Simulate a clean end of stream with fewer bytes than promised.
        request.data.content_length = Some(12);
        let mut remaining = 20;
        let result = request.image(response, &mut remaining).await;
        assert!(matches!(result, Err(Failure::BodyInterrupted)));
        request.finish("body_interrupted", None);
        assert_eq!(request.status, Some(200));
        assert_eq!(request.data.bytes_read, 5);
        assert_eq!(remaining, 15);
    }
}
