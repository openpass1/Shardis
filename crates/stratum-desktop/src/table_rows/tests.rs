use super::*;
use crate::{
    Command,
    service::batch::{Action, Request},
    ui_tests::{capture, click, drag, right},
};
use slint::{
    LogicalSize,
    platform::{Key, WindowEvent},
};

fn rows(n: usize) -> Vec<Row> {
    (1..=n)
        .map(|id| Row {
            key: id.to_string().into(),
            name: format!("Task {id}").into(),
            number: id as i32,
            stop: id.is_multiple_of(2),
            resume: !id.is_multiple_of(2),
            raise: id > 1,
            lower: id < n,
            ..Default::default()
        })
        .collect()
}

fn keys(marks: &TaskMarks) -> Vec<String> {
    marks
        .rows
        .iter()
        .filter(|r| r.marked)
        .map(|r| r.key.to_string())
        .collect()
}

#[test]
fn shift_uses_the_anchor_key_in_current_order() {
    use TaskGesture::*;
    let mut list = rows(8);
    let select = |m: &TaskMarks, i, ctrl, shift| highlight(m, &list, i, Select, ctrl, shift);
    let m = select(&TaskMarks::default(), 3, false, false);
    let m = select(&m, 1, false, true);
    assert_eq!(keys(&m), ["2", "3", "4"]);
    let m = select(&m, 5, false, true);
    assert_eq!(keys(&m), ["4", "5", "6"]);
    let m = select(&m, 0, true, false);
    let m = select(&m, 1, true, true);
    assert_eq!(keys(&m), ["1", "2", "4", "5", "6"]);
    list.reverse();
    let m = project(&list, &m.focus, &m.anchor, &selected(&m));
    assert_eq!(m.cursor, 6);
    assert_eq!(m.anchor, "1");
    assert_eq!(keys(&m), ["6", "5", "4", "2", "1"]);
    let m = highlight(&m, &list, 5, Navigate, false, true);
    assert_eq!(keys(&m), ["3", "2", "1"]);
    let m = highlight(&m, &list, 1, Navigate, true, false);
    assert_eq!(m.focus, "7");
    assert_eq!(keys(&m), ["3", "2", "1"]);
    let m = highlight(&m, &list, 1, Toggle, false, false);
    assert_eq!(keys(&m), ["7", "3", "2", "1"]);
}

#[test]
fn selection_does_not_transfer_to_new_or_filtered_rows() {
    let list = rows(1000);
    let m = highlight(
        &TaskMarks::default(),
        &list,
        1,
        TaskGesture::All,
        false,
        false,
    );
    assert_eq!(m.count, 1000);
    assert!(m.can_stop && m.can_resume && m.can_verify && m.can_purge);
    let mut visible = vec![
        Row {
            key: "new".into(),
            ..Default::default()
        },
        list[999].clone(),
    ];
    visible[1].original = true;
    let m = project(&visible, &visible[0].key, &m.anchor, &selected(&m));
    assert_eq!(m.anchor, "new");
    assert_eq!(keys(&m), ["1000"]);
    assert!(m.can_stop && !m.can_resume && !m.can_verify && !m.can_purge);
    let m = project(&list, &list[0].key, &m.anchor, &selected(&m));
    assert_eq!(keys(&m), ["1000"]);
    let m = highlight(&m, &list, 999, TaskGesture::Select, true, false);
    assert_eq!(m.count, 0);
    assert_eq!(m.focus, "1000");
    assert!(!m.can_stop && !m.can_resume && !m.can_verify && !m.can_purge);
}

// Shares Slint's test backend with desktop_views.
pub(crate) fn exercise() -> anyhow::Result<()> {
    let app = App::new()?;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    crate::bind(&app, tx);
    let mut list = rows(1000);
    let first = list[0].clone();
    assert!(sync(&app, &list, &first));
    app.set_current(first.clone());
    app.set_rows(view::model(list.clone()));
    app.set_counts(view::model(vec![1000, 0, 0, 0, 0, 0]));
    app.show()?;
    app.window().set_size(LogicalSize::new(1240., 900.));
    app.window().take_snapshot()?;
    let down = |key: Key| {
        app.window()
            .dispatch_event(WindowEvent::KeyPressed { text: key.into() })
    };
    let up = |key: Key| {
        app.window()
            .dispatch_event(WindowEvent::KeyReleased { text: key.into() })
    };
    let ctrl = |s: &str| {
        down(Key::Control);
        app.window()
            .dispatch_event(WindowEvent::KeyPressed { text: s.into() });
        app.window()
            .dispatch_event(WindowEvent::KeyReleased { text: s.into() });
        up(Key::Control);
    };
    let tap = |key: Key| {
        down(key);
        up(key);
    };
    let chosen = || keys(&app.get_task_marks());

    click(&app, 305., 198.);
    down(Key::Shift);
    drag(&app, 198., 330.);
    click(&app, 305., 330.);
    up(Key::Shift);
    assert_eq!(chosen(), ["2", "3", "4", "5"]);
    down(Key::Control);
    click(&app, 305., 242.);
    click(&app, 305., 462.);
    up(Key::Control);
    assert_eq!(chosen(), ["2", "4", "5", "8"]);
    assert_eq!(app.get_current().key, "8");
    assert!(app.get_table_focused());
    assert!(!sync(&app, &list, &first));
    assert!(sync(&app, &list, &list[7]));
    right(&app, 305., 330.);
    assert_eq!(chosen(), ["2", "4", "5", "8"]);
    assert_eq!(app.get_current().key, "5");
    assert_eq!(app.get_menu(), 1);
    capture(&app, "selected-tasks")?;
    while let Ok(c) = rx.try_recv() {
        assert!(
            matches!(c, Command::Select(_)),
            "modified gestures must never reorder the queue"
        );
    }
    click(&app, 412., 417.);
    assert!(
        matches!(rx.try_recv(), Ok(Command::Batch(Request::Submit { action: Action::Stop, keys, .. })) if keys == ["2", "4", "5", "8"])
    );
    assert!(app.get_pending_action());
    ctrl("к");
    assert!(rx.try_recv().is_err());
    app.set_pending_action(false);
    // Same exact group for a toolbar action and a Russian keyboard shortcut.
    click(&app, 330., 42.);
    assert!(
        matches!(rx.try_recv(), Ok(Command::Batch(Request::Submit { action: Action::Resume, keys, .. })) if keys == ["2", "4", "5", "8"])
    );
    app.set_pending_action(false);
    ctrl("у");
    assert!(
        matches!(rx.try_recv(), Ok(Command::Batch(Request::Submit { action: Action::Verify, keys, .. })) if keys == ["2", "4", "5", "8"])
    );
    app.set_pending_action(false);
    tap(Key::Delete);
    assert!(
        matches!(rx.try_recv(), Ok(Command::Batch(Request::Submit { action: Action::Remove, keys, .. })) if keys == ["2", "4", "5", "8"])
    );
    // Simulate the worker's preflight response, then dismiss the dialog.
    app.set_pending_action(false);
    app.set_batch_remove(true);
    app.set_modal(6);
    app.invoke_cancel();
    assert!(matches!(rx.try_recv(), Ok(Command::Cancel)));
    assert!(!app.get_batch_remove());
    down(Key::Shift);
    tap(Key::Delete);
    up(Key::Shift);
    let token = app.get_batch_token();
    assert!(
        matches!(rx.try_recv(), Ok(Command::Batch(Request::Submit { action: Action::Purge, keys, .. })) if keys == ["2", "4", "5", "8"])
    );
    app.set_pending_action(false);
    app.set_batch_remove(true);
    app.set_with_files(true);
    app.set_batch_summary("К удалению 4 · пропущено 0 · ошибок 0".into());
    app.set_batch_detail("Удаление с диска · до 5,1 ГБ".into());
    app.set_modal(6);
    capture(&app, "remove-group")?;
    tap(Key::Return);
    tap(Key::Return);
    assert!(
        matches!(rx.try_recv(), Ok(Command::Batch(Request::Confirm { token: current, purge: true })) if current == token)
    );
    assert!(rx.try_recv().is_err());
    app.set_batch_remove(false);
    app.set_pending_action(false);
    app.set_modal(0);
    right(&app, 305., 154.);
    assert_eq!(chosen(), ["1"]);
    app.set_menu(0);
    down(Key::Shift);
    tap(Key::DownArrow);
    tap(Key::DownArrow);
    up(Key::Shift);
    assert_eq!(chosen(), ["1", "2", "3"]);
    down(Key::Control);
    click(&app, 305., 198.);
    click(&app, 305., 242.);
    up(Key::Control);
    assert_eq!(chosen(), ["1"]);
    assert_eq!(app.get_current().key, "3");
    tap(Key::Delete);
    assert_eq!(app.get_remove_row().key, "1");
    app.invoke_cancel();
    assert_eq!(app.get_modal(), 0);
    ctrl("ф");
    assert_eq!(app.get_task_marks().count, 1000);
    click(&app, 305., 154.);
    ctrl("A");
    assert_eq!(app.get_task_marks().count, 1000);
    click(&app, 305., 154.);
    app.set_modal(1);
    ctrl("a");
    assert_eq!(chosen(), ["1"]);
    app.invoke_cancel();
    assert!(sync(&app, &list, &first));
    list.reverse();
    list[999].down = "1 MB/s".into();
    assert!(sync(&app, &list, &first));
    assert_eq!(app.get_task_marks().cursor, 999);
    assert_eq!(chosen(), ["1"]);
    app.hide()?;
    Ok(())
}
