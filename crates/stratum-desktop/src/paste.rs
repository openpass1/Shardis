//! Paste from the main window only pre-fills the Add dialog. Once the field
//! is focused, LineEdit owns the clipboard, cursor, selection and undo stack.
use arboard::Error;
use slint::winit_030::winit::keyboard::{Key, KeyCode, ModifiersState, PhysicalKey};

use super::{App, pasted_magnet};

pub fn shortcut(app: &App, key: &Key, physical: PhysicalKey, modifiers: ModifiersState) -> bool {
    app.get_modal() == 0
        && app.get_menu() == 0
        && !app.get_pending_action()
        && modifiers == ModifiersState::CONTROL
        && (matches!(key, Key::Character(c) if c.eq_ignore_ascii_case("v"))
            || physical == PhysicalKey::Code(KeyCode::KeyV))
}

pub fn open(app: &App, text: Result<String, Error>) {
    match text {
        Ok(text) => {
            if let Some(uri) = pasted_magnet(&text) {
                app.set_error_message("".into());
                app.set_magnet(uri.into());
                app.set_modal(1);
            }
        }
        Err(Error::ContentNotAvailable) => (),
        Err(_) => {
            app.set_error_message(
                crate::i18n::text("Не удалось прочитать буфер обмена. Повторите вставку.").into(),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use i_slint_backend_testing::{TestingBackend, TestingBackendOptions};
    use slint::{ComponentHandle, SharedString, platform::WindowEvent};

    #[test]
    fn only_a_main_window_paste_can_open_add() -> anyhow::Result<()> {
        i_slint_backend_testing::init_no_event_loop();
        let app = App::new()?;
        let ctrl = ModifiersState::CONTROL;
        let v = PhysicalKey::Code(KeyCode::KeyV);
        let key = |c: &str| Key::Character(c.into());
        for c in ["v", "V", "м", "М"] {
            assert!(shortcut(&app, &key(c), v, ctrl));
            assert!(!shortcut(&app, &key(c), v, ModifiersState::empty()));
            assert!(!shortcut(&app, &key(c), v, ctrl | ModifiersState::ALT));
        }
        let m = PhysicalKey::Code(KeyCode::KeyM);
        assert!(!shortcut(&app, &key("m"), m, ctrl));
        app.set_menu(1);
        assert!(!shortcut(&app, &key("v"), v, ctrl));
        app.set_menu(0);
        for modal in [1, 3, 4, 6, 13, 16] {
            app.set_modal(modal);
            assert!(!shortcut(&app, &key("м"), v, ctrl));
        }
        app.set_modal(0);
        open(&app, Ok(String::new()));
        open(&app, Ok("https://example.org/".into()));
        open(&app, Err(Error::ContentNotAvailable));
        assert!(app.get_error_message().is_empty());
        open(&app, Err(Error::ClipboardOccupied));
        assert!(!app.get_error_message().is_empty());
        assert_eq!(app.get_modal(), 0);
        assert!(app.get_magnet().is_empty());
        let uri = format!(
            "MAGNET:?xt=urn:btih:{}&dn=A%20B&tr=example",
            "ab".repeat(20)
        );
        open(&app, Ok(format!(" {uri}\r\n")));
        assert_eq!(app.get_magnet().as_str(), uri);
        assert!(app.get_error_message().is_empty());
        assert_eq!(app.get_modal(), 1);
        Ok(())
    }

    fn press(app: &App, modifier: slint::platform::Key, key: impl Into<SharedString>) {
        let modifier: SharedString = modifier.into();
        let text = key.into();
        let dispatch = |event| app.window().dispatch_event(event);
        dispatch(WindowEvent::KeyPressed {
            text: modifier.clone(),
        });
        dispatch(WindowEvent::KeyPressed { text: text.clone() });
        if matches!(text.as_str(), "v" | "м" | "V" | "М") {
            dispatch(WindowEvent::KeyPressRepeated { text: text.clone() });
        }
        dispatch(WindowEvent::KeyReleased { text });
        dispatch(WindowEvent::KeyReleased { text: modifier });
    }

    #[test]
    fn add_focuses_the_field_and_pastes_once_at_the_selection_or_cursor() -> anyhow::Result<()> {
        use slint::platform::Key::{Control, End, LeftArrow, Shift};
        slint::platform::set_platform(Box::new(TestingBackend::new(TestingBackendOptions {
            renderer_name: Some("software".into()),
            mock_time: true,
            threading: false,
        })))
        .unwrap();
        let app = App::new()?;
        app.show()?;
        app.window().set_size(slint::LogicalSize::new(1240., 762.));
        app.set_modal(1);
        // Render the conditional dialog. No pointer click is needed for focus.
        app.window().take_snapshot()?;
        app.set_magnet("X".into());
        press(&app, Control, "a");
        press(&app, Control, "c");
        for key in ["v", "м", "V", "М"] {
            app.set_magnet("abc".into());
            press(&app, Control, "a");
            press(&app, Control, key);
            assert_eq!(app.get_magnet().as_str(), "X");
            app.set_magnet("abc".into());
            press(&app, Control, End);
            press(&app, Shift, LeftArrow);
            press(&app, Control, key);
            assert_eq!(app.get_magnet().as_str(), "abX");
            app.set_magnet("abc".into());
            press(&app, Control, End);
            app.window().dispatch_event(WindowEvent::KeyPressed {
                text: LeftArrow.into(),
            });
            app.window().dispatch_event(WindowEvent::KeyReleased {
                text: LeftArrow.into(),
            });
            press(&app, Control, key);
            assert_eq!(app.get_magnet().as_str(), "abXc");
            assert_eq!(app.get_modal(), 1);
        }
        Ok(())
    }
}
