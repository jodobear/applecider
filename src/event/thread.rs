//! Offline resolution of marked replies.

use super::{ReplyError, VerifiedEvent, note_ancestry};
use std::collections::{HashMap, hash_map::Entry};

/// Where a verified event stands relative to a selected top-level note.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThreadPosition<'a> {
  /// Every parent up to the root was supplied and verified.
  Resolved,
  /// The first absent parent on the path from this note to the root.
  MissingParent(&'a str),
  /// Malformed ancestry, a cycle, or a path through an unrelated event.
  Invalid,
  /// A non-note or a note that makes no reply claim for this root.
  Excluded,
}

/// Follow marked reply chains within a caller-bounded slice of verified events.
///
/// Supply a top-level kind-1 root. Each distinct non-root event appears once,
/// in first input order. Several descendants may name the same missing parent.
/// Supply more events and call again to resolve those paths. No relay hints are
/// followed and even a fully resolved input cannot establish complete coverage.
///
/// Uses [`note_ancestry`] for each claim. Returns [`ReplyError`] for an invalid
/// root. Invalid descendants are reported individually.
pub fn resolve_note_thread<'a>(
  root: &VerifiedEvent,
  notes: &'a [VerifiedEvent],
) -> Result<Vec<(&'a VerifiedEvent, ThreadPosition<'a>)>, ReplyError> {
  use ThreadPosition::*;
  if note_ancestry(root)?.is_some() {
    return Err(ReplyError::WrongRoot);
  }
  let root = &root.as_event().id;
  let mut links = HashMap::new();
  let mut unique = Vec::new();
  for note in notes {
    let id = note.as_event().id.as_str();
    if id == root {
      continue;
    }
    if let Entry::Vacant(entry) = links.entry(id) {
      entry.insert(match note_ancestry(note) {
        Ok(Some(claim)) if claim.root == root => {
          if claim.parent == root {
            Link::Done(Resolved)
          } else {
            Link::Parent(claim.parent)
          }
        }
        Ok(_) | Err(ReplyError::NotNote) => Link::Done(Excluded),
        Err(_) => Link::Done(Invalid),
      });
      unique.push(note);
    }
  }
  Ok(
    unique
      .into_iter()
      .map(|note| {
        let position = resolve(&note.as_event().id, &mut links);
        (note, position)
      })
      .collect(),
  )
}

#[derive(Clone, Copy)]
enum Link<'a> {
  Parent(&'a str),
  Done(ThreadPosition<'a>),
}

fn resolve<'a>(mut id: &'a str, links: &mut HashMap<&'a str, Link<'a>>) -> ThreadPosition<'a> {
  use ThreadPosition::*;
  let mut path = Vec::new();
  let end = loop {
    let Some(link) = links.get_mut(id) else {
      break MissingParent(id);
    };
    match *link {
      Link::Done(Excluded) if !path.is_empty() => break Invalid,
      Link::Done(position) => break position,
      Link::Parent(parent) => {
        // A second visit before the path resolves means a cycle.
        *link = Link::Done(Invalid);
        path.push(id);
        id = parent;
      }
    }
  };
  // Each edge is traversed at most once, even with children before parents.
  for id in path {
    links.insert(id, Link::Done(end));
  }
  end
}

#[test]
fn cyclic_claims_invalidate_the_entire_path() {
  let mut links = HashMap::from([
    ("child", Link::Parent("a")),
    ("a", Link::Parent("b")),
    ("b", Link::Parent("a")),
  ]);
  for id in ["child", "a", "b"] {
    assert_eq!(resolve(id, &mut links), ThreadPosition::Invalid);
  }
}
