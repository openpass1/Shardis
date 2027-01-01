//! A checked input belongs to one immutable torrent and one chosen path.
//! Neither loading a site file nor comparing it opens a network session.
use std::sync::mpsc;

use shardis::{engine::CheckedOriginal, metainfo::Preview};

use super::*;
use crate::service::Command;

pub(super) const MODAL: i32 = 14;
const UNAVAILABLE: &str = "Служба раздач недоступна";

pub(super) struct Input {
    pub(super) preview: Preview,
    pub(super) path: Option<PathBuf>,
}

#[derive(Default)]
pub(super) struct State {
    pub(super) input: Option<Input>,
    pub(super) checked: Option<Box<CheckedOriginal>>,
}

fn pick() -> Result<Option<Preview>> {
    rfd::FileDialog::new()
        .add_filter("BitTorrent", &["torrent"])
        .pick_file()
        .map(|path| Preview::open_original(&path))
        .transpose()
}

fn describe(input: &Preview, reference: Option<&Preview>) -> Result<String> {
    let meta = &input.meta;
    let kind = if meta.is_v2() {
        crate::i18n::text("Публичная v2")
    } else if meta.private {
        crate::i18n::text("Приватная v1 • только трекер")
    } else {
        crate::i18n::text("Публичная v1")
    };
    let total = view::bytes(meta.selected_size(&[]));
    let mut label = crate::tr_format!(
        "{}\n{kind}   •   {} файлов   •   {total}   •   трекеров {}",
        "{}\n{kind}   •   {} files   •   {total}   •   {} trackers",
        meta.name,
        meta.files.len(),
        meta.trackers.len(),
    );
    if let Some(previous) = reference {
        label.push('\n');
        label.push_str(&input.differences(previous)?);
    }
    Ok(label)
}

impl Dialog {
    pub(super) fn open_original(&mut self, app: &App, name: &str) -> Result<()> {
        let site = if name == "site" {
            match pick() {
                Ok(Some(preview)) => Some(preview),
                Ok(None) => return Ok(()),
                Err(err) => {
                    if app.get_modal() == 1 {
                        app.set_error_message(format!("{err:#}").into());
                    } else {
                        app.set_create_error(format!("{err:#}").into());
                    }
                    return Ok(());
                }
            }
        } else {
            None
        };
        self.show_original(app, site)
    }

    pub(super) fn show_original(&mut self, app: &App, site: Option<Preview>) -> Result<()> {
        let own = self.original.input.as_ref();
        let reference = own.map(|saved| &saved.preview);
        let comparison = if site.is_some() { reference } else { None };
        let preview = site
            .or_else(|| reference.cloned())
            .context(crate::i18n::text("Выберите .torrent"))?;
        let summary = describe(&preview, comparison)?;
        let path = own
            .filter(|saved| saved.preview.meta.multi == preview.meta.multi)
            .and_then(|saved| saved.path.clone());
        self.reset(app);
        app.set_error_message("".into());
        app.set_magnet("".into());
        app.set_origin_summary(summary.into());
        if let Some(path) = &path {
            app.set_origin_path(path.to_string_lossy().as_ref().into());
        }
        self.original.input = Some(Input { path, preview });
        app.set_modal(MODAL);
        Ok(())
    }

    fn clear_check(&mut self, app: &App) {
        self.original.checked = None;
        app.set_origin_ready(false);
        app.set_create_progress(0.);
        app.set_create_status("".into());
    }

    pub(super) fn original_command(&mut self, app: &App, name: &str) -> Result<()> {
        app.set_create_error("".into());
        let input = self
            .original
            .input
            .as_ref()
            .context(crate::i18n::text("Выберите .torrent"))?;
        match name {
            "compare" => {
                if let Some(other) = pick()? {
                    let summary = describe(&input.preview, Some(&other))?;
                    app.set_origin_summary(summary.into());
                }
            }
            "source" => {
                let picker = rfd::FileDialog::new();
                let path = if input.preview.meta.multi {
                    picker
                        .set_title(crate::i18n::text("Папка с исходными файлами"))
                        .pick_folder()
                } else {
                    picker
                        .set_title(crate::i18n::text("Исходный файл"))
                        .pick_file()
                };
                if let Some(path) = path {
                    self.choose_original(app, path)?;
                }
            }
            "check" => {
                let path = input
                    .path
                    .clone()
                    .context(crate::i18n::text("Выберите данные"))?;
                let preview = input.preview.clone();
                let service = self
                    .channel
                    .clone()
                    .context(crate::i18n::text(UNAVAILABLE))?;
                self.clear_check(app);
                self.start(
                    app,
                    crate::i18n::text("Проверяем исходные файлы…"),
                    move |p| {
                        let (tx, rx) = mpsc::channel();
                        service
                            .send(Command::OriginalContext(tx))
                            .map_err(|_| anyhow::anyhow!(crate::i18n::text(UNAVAILABLE)))?;
                        let context = rx.recv().context(crate::i18n::text(UNAVAILABLE))??;
                        let total = preview.meta.selected_size(&[]);
                        p.total.store(total, Ordering::Release);
                        let result = context.check(preview, &path, &p.stop, |n| {
                            p.done.store(n, Ordering::Release);
                        })?;
                        Ok(Finished::Checked(Box::new(result)))
                    },
                )?;
            }
            "seed" => {
                let service = self
                    .channel
                    .clone()
                    .context(crate::i18n::text(UNAVAILABLE))?;
                let checked = self
                    .original
                    .checked
                    .take()
                    .context(crate::i18n::text("Проверьте файлы"))?;
                self.clear_check(app);
                self.start(
                    app,
                    crate::i18n::text("Добавляем раздачу…"),
                    move |_| {
                        let (tx, rx) = mpsc::channel();
                        service
                            .send(Command::SeedOriginal(checked, tx))
                            .map_err(|_| anyhow::anyhow!(crate::i18n::text(UNAVAILABLE)))?;
                        rx.recv().context(crate::i18n::text(UNAVAILABLE))??;
                        Ok(Finished::Started)
                    },
                )?;
                app.set_origin_committing(true);
            }
            _ => (),
        }
        Ok(())
    }

    pub(super) fn choose_original(&mut self, app: &App, path: PathBuf) -> Result<()> {
        self.clear_check(app);
        let input = self
            .original
            .input
            .as_mut()
            .context(crate::i18n::text("Выберите .torrent"))?;
        app.set_origin_path(path.to_string_lossy().as_ref().into());
        input.path = Some(path);
        Ok(())
    }
}
