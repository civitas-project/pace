//! Dependency-aware destruction: `child -> parent` means the child
//! depends on the parent and must be destroyed first. Destroying the
//! parent alone is rejected; group destruction runs in dependency order.
//!
//! Run with `cargo run --example dependencies`.

use std::cell::RefCell;
use std::rc::Rc;

use pace::{Config, Error, LocalPace};

struct Guard(&'static str, Rc<RefCell<Vec<&'static str>>>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.1.borrow_mut().push(self.0);
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pace = LocalPace::new(Config::new(256 * 1024))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let parent = pace
        .insert(Guard("parent", Rc::clone(&log)))
        .map_err(|err| err.error)?;
    let child = pace
        .insert(Guard("child", Rc::clone(&log)))
        .map_err(|err| err.error)?;
    pace.add_dependency(child, parent)?;

    assert_eq!(pace.destroy(parent), Err(Error::DependencyFailed));
    assert_eq!(pace.group_destroy(&[parent.any(), child.any()])?, 2);
    assert_eq!(*log.borrow(), ["child", "parent"]);

    pace.try_close()?;
    println!("dependencies OK");
    Ok(())
}
