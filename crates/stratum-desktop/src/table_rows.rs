//! Selection is keyed by task identity. The cursor is an index only for Slint's
//! virtualized list. A focused task can be outside the highlighted set.
use std::collections::HashSet;

use slint::{ComponentHandle, Model, SharedString};

use crate::{
    App, Row, Sender, TaskGesture, TaskMark, TaskMarks, menu_action, service::batch, view,
};

#[cfg(test)]
pub(crate) mod tests;

fn selected(marks: &TaskMarks) -> HashSet<SharedString> {
    marks
        .rows
        .iter()
        .filter(|m| m.marked)
        .map(|m| m.key)
        .collect()
}

fn project(
    rows: &[Row],
    focus: &SharedString,
    anchor: &SharedString,
    keys: &HashSet<SharedString>,
) -> TaskMarks {
    let mut marks = TaskMarks {
        focus: focus.clone(),
        anchor: focus.clone(),
        cursor: -1,
        ..Default::default()
    };
    let mut projected = Vec::with_capacity(rows.len());
    for (i, row) in rows.iter().enumerate() {
        if row.key == *focus {
            marks.cursor = i as i32;
        }
        if row.key == *anchor {
            marks.anchor = anchor.clone();
        }
        let marked = keys.contains(&row.key);
        if marked {
            marks.count += 1;
            marks.can_resume |= row.resume;
            marks.can_stop |= row.stop;
            marks.can_verify |= !row.auditing && !row.original && !row.stopping;
            marks.can_purge |= !row.original;
        }
        projected.push(TaskMark {
            key: row.key.clone(),
            marked,
        });
    }
    marks.rows = view::model(projected);
    marks
}

// A snapshot queued before the last click may describe the previous details
// panel. Wait for Select to catch up unless the focused task has disappeared.
pub fn sync(app: &App, rows: &[Row], current: &Row) -> bool {
    let previous = app.get_task_marks();
    if previous.awaiting
        && previous.focus != current.key
        && rows.iter().any(|r| r.key == previous.focus)
    {
        return false;
    }
    let mut keys = selected(&previous);
    if previous.rows.row_count() == 0 && !current.key.is_empty() {
        keys.insert(current.key.clone());
    }
    let mut marks = project(rows, &current.key, &previous.anchor, &keys);
    if app.get_menu() == 1 {
        let key = app.get_menu_row().key;
        if marks.count != previous.count || !keys.contains(&key) {
            app.set_menu(0);
        } else if let Some(row) = rows.iter().find(|r| r.key == key) {
            app.set_menu_row(row.clone());
        } else {
            app.set_menu(0);
        }
    }
    if app.get_modal() == 6 && !app.get_batch_remove() && !app.get_pending_action() {
        let key = app.get_remove_row().key;
        if !rows.iter().any(|r| r.key == key) {
            app.invoke_cancel();
        }
    }
    if marks.rows.iter().eq(previous.rows.iter()) {
        marks.rows = previous.rows.clone();
    }
    if marks != previous {
        app.set_task_marks(marks);
    }
    true
}

fn highlight(
    old: &TaskMarks,
    rows: &[Row],
    index: usize,
    gesture: TaskGesture,
    ctrl: bool,
    shift: bool,
) -> TaskMarks {
    let focus = &rows[index].key;
    let mut anchor = &old.anchor;
    let mut keys = selected(old);
    match gesture {
        TaskGesture::All => keys.extend(rows.iter().map(|r| r.key.clone())),
        TaskGesture::Context if keys.contains(focus) => {}
        TaskGesture::Navigate if ctrl && !shift => {}
        _ if shift => {
            let from = rows.iter().position(|r| r.key == *anchor).unwrap_or(index);
            if !ctrl {
                keys.clear();
            }
            keys.extend(
                rows[from.min(index)..=from.max(index)]
                    .iter()
                    .map(|r| r.key.clone()),
            );
        }
        _ if ctrl || gesture == TaskGesture::Toggle => {
            anchor = focus;
            if !keys.remove(focus) {
                keys.insert(focus.clone());
            }
        }
        _ => {
            anchor = focus;
            keys.clear();
            keys.insert(focus.clone());
        }
    }
    let mut marks = project(rows, focus, anchor, &keys);
    marks.awaiting = old.awaiting || old.focus != *focus;
    marks
}

// Toolbar, keyboard and context menu all use the same snapshot and checks.
// In particular, Ctrl can leave a single highlighted task away from focus.
pub fn dispatch(app: &App, service: &Sender, name: &str) {
    if app.get_pending_action() || app.get_modal() != 0 || app.get_menu() != 0 {
        return;
    }
    let marks = app.get_task_marks();
    let enabled = match name {
        "stop" => marks.can_stop,
        "resume" => marks.can_resume,
        "verify" => marks.can_verify,
        "remove" => marks.count > 0,
        "purge" => marks.can_purge,
        "up" | "down" => marks.count == 1,
        _ => false,
    };
    if !enabled {
        return;
    }
    let keys: Vec<String> = marks
        .rows
        .iter()
        .filter(|m| m.marked)
        .map(|m| m.key.to_string())
        .collect();
    app.set_error_message("".into());
    let result = match keys.as_slice() {
        [] => return,
        [key] => {
            let Some(row) = app.get_rows().iter().find(|r| r.key.as_str() == key) else {
                return;
            };
            if matches!(name, "remove" | "purge") {
                app.set_batch_remove(false);
                app.set_with_files(name == "purge" && !row.original);
                app.set_remove_row(row);
                app.set_modal(6);
                return;
            }
            menu_action(service, name, row, Default::default())
        }
        _ => batch::submit(app, service, keys, name),
    };
    if let Err(e) = result {
        app.set_error_message(format!("{e:#}").into());
    }
}

pub fn bind(app: &App, service: Sender) {
    let weak = app.as_weak();
    app.on_request_remove(move |purge| {
        let Some(app) = weak.upgrade() else { return };
        if matches!(app.get_menu(), 0 | 1) {
            app.set_menu(0);
            dispatch(&app, &service, if purge { "purge" } else { "remove" });
        }
    });
    let weak = app.as_weak();
    app.on_mark_task(move |gesture, index, ctrl, shift| {
        let Some(app) = weak.upgrade() else { return };
        if app.get_modal() != 0 || app.get_menu() != 0 || app.get_pending_action() {
            return;
        }
        let rows: Vec<_> = app.get_rows().iter().collect();
        let Some(row) = rows.get(index as usize) else {
            return;
        };
        let marks = highlight(
            &app.get_task_marks(),
            &rows,
            index as usize,
            gesture,
            ctrl,
            shift,
        );
        app.set_task_marks(marks);
        app.invoke_mark_row(row.clone());
    });
}
