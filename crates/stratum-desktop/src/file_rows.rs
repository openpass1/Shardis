//! Temporary highlights in Files are separate from the queue's download set.
//! A refresh may replace every Line. Only the same torrent and file IDs can
//! keep the cursor, range anchor and selection.
use slint::{ComponentHandle, Model, ModelRc, SharedString};

use crate::{App, Command, FileGesture, FileMark, FileMarks, Line, Row, Sender, view};

fn interactive(app: &App) -> bool {
    app.get_tab() == 1
        && app.get_modal() == 0
        && app.get_menu() == 0
        && !app.get_pending_action()
}

fn summarize(marks: &mut FileMarks, item: &Row, lines: &ModelRc<Line>) -> bool {
    if marks.key != item.key || marks.rows.row_count() != lines.row_count() {
        return false;
    }
    let mut download = false;
    let mut skip = false;
    let mut remaining = false;
    marks.count = 0;
    for (line, mark) in lines.iter().zip(marks.rows.iter()) {
        if !line.file || line.id != mark.id || line.id < 0 {
            return false;
        }
        if mark.marked {
            marks.count += 1;
            download |= !line.selected || (item.resume && !line.complete);
            skip |= line.selected;
        } else {
            remaining |= line.selected && !line.empty_file;
        }
    }
    let editable = item.can_choose && !item.auditing && !item.original;
    marks.can_download = editable && download;
    marks.can_skip = editable && skip && remaining;
    true
}

pub fn sync(app: &App) {
    let item = app.get_current();
    let lines = app.get_lines();
    let mut marks = app.get_file_marks();
    if app.get_tab() != 1 || item.key.is_empty() || !lines.row_data(0).is_some_and(|l| l.file) {
        if !marks.key.is_empty() {
            app.set_file_marks(FileMarks::default());
        }
        return;
    }
    let old = (marks.can_download, marks.can_skip);
    if !summarize(&mut marks, &item, &lines) {
        app.set_file_marks(FileMarks {
            key: item.key,
            rows: view::model(
                lines
                    .iter()
                    .map(|line| FileMark {
                        id: line.id,
                        marked: false,
                    })
                    .collect(),
            ),
            cursor: -1,
            anchor: -1,
            ..Default::default()
        });
    } else if old != (marks.can_download, marks.can_skip) {
        app.set_file_marks(marks);
    }
}

fn highlight(marks: &mut FileMarks, gesture: FileGesture, index: i32, ctrl: bool, shift: bool) {
    use FileGesture::*;
    let Some(target) = marks.rows.row_data(index as usize) else {
        return;
    };
    marks.cursor = index;
    // Right-clicking a highlighted row operates on the whole group. Ctrl+Arrow
    // moves just the cursor so Space can toggle a non-adjacent row.
    if (gesture == Context && target.marked) || (gesture == Navigate && ctrl && !shift) {
        return;
    }
    if !shift || marks.anchor < 0 {
        marks.anchor = index;
    }
    let range = marks.anchor.min(index)..=marks.anchor.max(index);
    marks.rows = view::model(
        marks
            .rows
            .iter()
            .enumerate()
            .map(|(i, mut row)| {
                let i = i as i32;
                row.marked = if gesture == All {
                    true
                } else if shift {
                    range.contains(&i) || (ctrl && row.marked)
                } else if gesture == Toggle || ctrl {
                    row.marked ^ (index == i)
                } else {
                    index == i
                };
                row
            })
            .collect(),
    );
}

fn submit(app: &App, service: &Sender, key: SharedString, download: bool) {
    if !interactive(app) || key.is_empty() || key != app.get_current().key {
        return;
    }
    sync(app);
    let marks = app.get_file_marks();
    let allowed = if download {
        marks.can_download
    } else {
        marks.can_skip
    };
    if marks.key != key || !allowed {
        return;
    }
    let mut ids: Vec<_> = marks
        .rows
        .iter()
        .filter(|m| m.marked)
        .map(|m| m.id as u32)
        .collect();
    ids.sort_unstable();
    app.set_error_message("".into());
    app.set_pending_action(true);
    if service
        .send(Command::SetFiles(key.to_string(), ids, download))
        .is_err()
    {
        app.set_pending_action(false);
        app.set_error_message(crate::i18n::text("Служба очереди недоступна").into());
    }
}

pub fn bind(app: &App, service: Sender) {
    let weak = app.as_weak();
    app.on_mark_file(move |gesture, index, ctrl, shift| {
        let Some(app) = weak.upgrade() else { return };
        if !interactive(&app) {
            return;
        }
        sync(&app);
        let mut marks = app.get_file_marks();
        highlight(&mut marks, gesture, index, ctrl, shift);
        if summarize(&mut marks, &app.get_current(), &app.get_lines()) {
            app.set_file_marks(marks);
        }
    });
    let weak = app.as_weak();
    app.on_set_files(move |key, download| {
        if let Some(app) = weak.upgrade() {
            submit(&app, &service, key, download);
        }
    });
}
