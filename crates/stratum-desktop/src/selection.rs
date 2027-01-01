//! A folder is a contiguous range in display order. Only leaf IDs cross the
//! engine boundary, even when folders are collapsed or metadata has padding.
use std::{cell::RefCell, ops::Range};

use shardis::metainfo::File;
use slint::{ComponentHandle, Model, ModelNotify, ModelRc, ModelTracker};

use crate::{App, Choice, ChoiceAction, view};

struct Leaf {
    id: u32,
    size: u64,
    checked: bool,
    marked: bool,
}

struct Node {
    name: String,
    depth: usize,
    folder: bool,
    folded: bool,
    files: Range<usize>,
}

#[derive(Default)]
pub struct Tree {
    files: Vec<Leaf>,
    nodes: Vec<Node>,
    visible: Vec<usize>,
    anchor: Option<Range<usize>>,
}

impl Tree {
    /// An empty magnet selection means nothing matched. Queue entries that
    /// don't list individual file IDs pass None (all files).
    pub fn new(files: &[File], selection: Option<&[u32]>) -> Self {
        let mut order: Vec<_> = files.iter().collect();
        order.sort_by(|a, b| a.name.split('/').cmp(b.name.split('/')));
        let mut tree = Self::default();
        let mut folders: Vec<usize> = Vec::new();
        for (index, file) in order.into_iter().enumerate() {
            let mut name = file.name.as_str();
            let mut depth = 0;
            while let Some((part, rest)) = name.split_once('/') {
                if folders
                    .get(depth)
                    .is_none_or(|&i| tree.nodes[i].name != part)
                {
                    folders.truncate(depth);
                    folders.push(tree.nodes.len());
                    tree.nodes.push(Node {
                        name: part.to_owned(),
                        depth,
                        folder: true,
                        folded: false,
                        files: index..index + 1,
                    });
                }
                tree.nodes[folders[depth]].files.end = index + 1;
                name = rest;
                depth += 1;
            }
            folders.truncate(depth);
            tree.nodes.push(Node {
                name: name.to_owned(),
                depth,
                folder: false,
                folded: false,
                files: index..index + 1,
            });
            tree.files.push(Leaf {
                id: file.id,
                size: file.size,
                checked: selection.is_none_or(|ids| ids.binary_search(&file.id).is_ok()),
                marked: false,
            });
        }
        tree.visible = (0..tree.nodes.len()).collect();
        tree
    }

    pub fn show(self, app: &App, key: &str) {
        app.set_modal(3);
        app.set_edit_key(key.into());
        self.attach(app);
    }

    pub fn attach(self, app: &App) {
        self.summary(app);
        app.set_choices(ModelRc::new(Choices {
            tree: RefCell::new(self),
            notify: ModelNotify::default(),
        }));
    }

    fn summary(&self, app: &App) {
        let mut count = 0;
        let mut size = 0_u64;
        let mut marked = 0;
        for f in &self.files {
            marked += i32::from(f.marked);
            if f.checked {
                count += 1;
                size = size.saturating_add(f.size);
            }
        }
        let label = if app.get_modal() == crate::creator::MODAL {
            crate::i18n::text("В раздаче")
        } else {
            crate::i18n::text("К загрузке")
        };
        app.set_selection(
            crate::tr_format!(
                "{label}   {count} из {}   ·   {}",
                "{label}   {count} of {}   ·   {}",
                self.files.len(),
                view::bytes(size)
            )
            .into(),
        );
        app.set_has_data(size > 0);
        app.set_marked(marked);
    }

    fn checked_ids(&self) -> Vec<u32> {
        let mut ids: Vec<_> = self
            .files
            .iter()
            .filter(|f| f.checked)
            .map(|f| f.id)
            .collect();
        ids.sort_unstable();
        ids
    }

    fn row(&self, index: usize) -> Option<Choice> {
        let node = &self.nodes[*self.visible.get(index)?];
        let files = &self.files[node.files.clone()];
        let checked = files.iter().filter(|f| f.checked).count();
        let size = files.iter().fold(0_u64, |s, f| s.saturating_add(f.size));
        Some(Choice {
            name: node.name.as_str().into(),
            size: view::bytes(size).into(),
            depth: node.depth as i32,
            checked: checked == files.len(),
            partial: checked > 0 && checked < files.len(),
            marked: files.iter().all(|f| f.marked),
            folded: node.folded,
            folder: node.folder,
            count: if node.folder {
                format!("{checked} / {}", files.len()).into()
            } else {
                Default::default()
            },
        })
    }

    fn set_marked_files(&mut self, checked: bool) {
        for f in &mut self.files {
            if f.marked {
                f.checked = checked;
            }
        }
    }

    fn apply(&mut self, action: ChoiceAction, index: usize, ctrl: bool, shift: bool) {
        use ChoiceAction::*;
        let Some(&node) = self.visible.get(index) else {
            return;
        };
        let mut range = self.nodes[node].files.clone();
        match action {
            All | NoneChecked => {
                for f in &mut self.files {
                    f.checked = action == All;
                }
            }
            Include | Exclude => self.set_marked_files(action == Include),
            Fold => {
                self.nodes[node].folded ^= true;
                self.visible.clear();
                let mut skip = 0;
                for (i, row) in self.nodes.iter().enumerate() {
                    if row.files.start >= skip {
                        self.visible.push(i);
                        if row.folded {
                            skip = row.files.end;
                        }
                    }
                }
                self.anchor = None;
            }
            Mark => {
                let marked = !ctrl || shift || !self.files[range.clone()].iter().all(|f| f.marked);
                if !ctrl {
                    for f in &mut self.files {
                        f.marked = false;
                    }
                }
                if shift && let Some(anchor) = &self.anchor {
                    range = anchor.start.min(range.start)..anchor.end.max(range.end);
                } else {
                    self.anchor = Some(range.clone());
                }
                for f in &mut self.files[range] {
                    f.marked = marked;
                }
            }
            Toggle => {
                let checked = !self.files[range.clone()].iter().all(|f| f.checked);
                if self.files[range.clone()].iter().all(|f| f.marked) {
                    self.set_marked_files(checked);
                } else {
                    for f in &mut self.files[range] {
                        f.checked = checked;
                    }
                }
            }
        }
    }
}

/// ListView requests display rows lazily. Folding never discards child state.
struct Choices {
    tree: RefCell<Tree>,
    notify: ModelNotify,
}

impl Model for Choices {
    type Data = Choice;
    fn row_count(&self) -> usize {
        self.tree.borrow().visible.len()
    }
    fn row_data(&self, i: usize) -> Option<Choice> {
        self.tree.borrow().row(i)
    }
    fn model_tracker(&self) -> &dyn ModelTracker {
        &self.notify
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

pub fn ids(app: &App) -> Vec<u32> {
    app.get_choices()
        .as_any()
        .downcast_ref::<Choices>()
        .map(|model| model.tree.borrow().checked_ids())
        .unwrap_or_default()
}

pub fn bind(app: &App) {
    let weak = app.as_weak();
    app.on_choose(move |action, index, ctrl, shift| {
        let Some(app) = weak.upgrade() else { return };
        if app.get_pending_action()
            || (app.get_modal() == crate::creator::MODAL
                && (app.get_create_busy() || app.get_create_done()))
        {
            return;
        }
        let choices = app.get_choices();
        if let Some(model) = choices.as_any().downcast_ref::<Choices>() {
            model
                .tree
                .borrow_mut()
                .apply(action, index as usize, ctrl, shift);
            model.tree.borrow().summary(&app);
            model.notify.reset();
        }
    });
}

#[test]
fn nested_folders_remain_independently_selectable_beyond_visual_indentation() {
    let prefix = "dir/".repeat(32);
    let files = ["a/one", "b/two"].map(|name| File {
        id: u32::from(name.starts_with('b')),
        name: format!("{prefix}{name}"),
        size: 1024,
    });
    let mut tree = Tree::new(&files, None);
    assert_eq!(tree.row(32).unwrap().name.as_str(), "a");
    tree.apply(ChoiceAction::Toggle, 32, false, false);
    assert_eq!(tree.checked_ids(), [1]);
    tree.apply(ChoiceAction::Fold, 31, false, false);
    assert_eq!(tree.visible.len(), 32);
    assert!(tree.row(31).unwrap().partial);
}

#[test]
fn large_nested_selection_uses_original_ids_including_padding_gaps() {
    use ChoiceAction::*;
    let files: Vec<_> = (0..4096)
        .map(|i| File {
            id: 2 * i,
            name: format!("docs/{}/{i:04}.pdf", i % 2),
            size: 1024,
        })
        .collect();
    let mut tree = Tree::new(&files, Some(&[]));
    assert!(tree.checked_ids().is_empty());
    assert_eq!(tree.visible.len(), 4099);
    tree.apply(Fold, 1, false, false); // docs/0
    assert_eq!(tree.visible.len(), 2051);
    tree.apply(Mark, 1, false, false);
    tree.apply(Include, 0, false, false);
    assert_eq!(
        tree.checked_ids(),
        (0..2048).map(|i| 4 * i).collect::<Vec<_>>()
    );
    assert!(tree.row(0).unwrap().partial);
    assert!(tree.row(1).unwrap().checked);
    assert!(!tree.row(2).unwrap().checked);
    tree.apply(Mark, 2, false, true); // both folders, including hidden files
    tree.apply(Include, 0, false, false);
    assert!(tree.row(0).unwrap().checked);
    tree.apply(Mark, 1, true, false); // remove docs/0 from the highlighted set
    tree.apply(Exclude, 0, false, false);
    assert!(tree.row(1).unwrap().checked);
    assert!(!tree.row(2).unwrap().checked);
    tree.apply(All, 0, false, false);
    assert_eq!(tree.checked_ids().len(), files.len());
}
