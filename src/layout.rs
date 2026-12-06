//! Checked layout arithmetic.
//!
//! Wrapper around `std::alloc::Layout` where every construction and every
//! arithmetic operation is checked. No overflow can produce a usable layout
//!. Zero-size layouts are represented logically without calling
//! the backend allocator.

use std::alloc::Layout;

type Extent = (usize, usize);

/// Checked layout: size and alignment, both validated, with padding made
/// explicit so the bytes charged to the budget equal the bytes reserved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckedLayout {
    layout: Layout,
}

impl CheckedLayout {
    /// Constructs a layout, returning `None` when the alignment is not a power
    /// of two or the size cannot be represented.
    pub fn from_size_align(size: usize, align: usize) -> Option<Self> {
        if !align.is_power_of_two() {
            return None;
        }
        Layout::from_size_align(size, align)
            .ok()
            .map(|layout| Self { layout })
    }

    pub fn size(&self) -> usize {
        self.layout.size()
    }

    pub fn align(&self) -> usize {
        self.layout.align()
    }

    /// Size rounded up to alignment: the payload plus internal padding, i.e.
    /// the bytes actually charged to the ledger and backend.
    pub fn padded_size(&self) -> usize {
        let size = self.layout.size();
        let align = self.layout.align();
        let remainder = size & (align - 1);
        if remainder == 0 {
            size
        } else {
            size.checked_add(align - remainder)
                .expect("padded layout size overflow")
        }
    }

    /// Checked byte range `[base, base + len)` inside `[0, cap)`.
    pub fn checked_range(base: usize, len: usize, cap: usize) -> Option<(usize, usize)> {
        let end = base.checked_add(len)?;
        (end <= cap).then_some((base, end))
    }

    /// Returns `true` if `[a.0, a.0 + a.1)` and `[b.0, b.0 + b.1)` overlap
    /// (treating overflow conservatively as overlap).
    pub fn extents_overlap(a: (usize, usize), b: (usize, usize)) -> bool {
        if a.1 == 0 || b.1 == 0 {
            return false;
        }
        let Some(a_end) = a.0.checked_add(a.1) else {
            return true;
        };
        let Some(b_end) = b.0.checked_add(b.1) else {
            return true;
        };
        a.0 < b_end && b.0 < a_end
    }

    pub fn extent_fit(
        base: usize,
        len: usize,
        size: usize,
        align: usize,
    ) -> Option<(usize, usize)> {
        if size == 0 {
            return None;
        }
        let limit = base.checked_add(len)?;
        let start = Self::align_up(base, align)?;
        let end = start.checked_add(size)?;
        (end <= limit).then_some((start, end))
    }

    pub fn extent_split(
        base: usize,
        len: usize,
        size: usize,
        align: usize,
    ) -> Option<(Extent, Extent, Extent)> {
        let (start, end) = Self::extent_fit(base, len, size, align)?;
        Some(((base, start - base), (start, size), (end, base + len - end)))
    }

    pub fn extent_coalesce(left: (usize, usize), right: (usize, usize)) -> Option<(usize, usize)> {
        if left.1 == 0 || right.1 == 0 || left.0.checked_add(left.1)? != right.0 {
            return None;
        }
        right.0.checked_add(right.1)?;
        Some((left.0, left.1.checked_add(right.1)?))
    }

    /// Rounds `size` up to `alignment` (must be a power of two); `None` on
    /// invalid alignment or overflow.
    pub fn align_up(size: usize, alignment: usize) -> Option<usize> {
        if !alignment.is_power_of_two() {
            return None;
        }
        let remainder = size & (alignment - 1);
        if remainder == 0 {
            Some(size)
        } else {
            size.checked_add(alignment - remainder)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extent_split_preserves_alignment_gap_and_tail() {
        assert_eq!(
            CheckedLayout::extent_split(3, 20, 8, 8),
            Some(((3, 5), (8, 8), (16, 7)))
        );
        assert_eq!(CheckedLayout::extent_split(3, 12, 8, 8), None);
        assert_eq!(
            CheckedLayout::extent_split(0, 8, 8, 1),
            Some(((0, 0), (0, 8), (8, 0)))
        );
    }

    #[test]
    fn extent_coalesce_requires_checked_adjacency() {
        assert_eq!(
            CheckedLayout::extent_coalesce((3, 5), (8, 7)),
            Some((3, 12))
        );
        assert_eq!(CheckedLayout::extent_coalesce((3, 5), (9, 7)), None);
        assert_eq!(CheckedLayout::extent_coalesce((3, 5), (7, 7)), None);
        assert_eq!(
            CheckedLayout::extent_coalesce((usize::MAX, 1), (0, 1)),
            None
        );
        assert_eq!(
            CheckedLayout::extent_coalesce((0, 1), (1, usize::MAX)),
            None
        );
        assert_eq!(CheckedLayout::extent_coalesce((0, 0), (0, 1)), None);
    }

    #[test]
    fn extent_fit_checks_alignment_and_bounds() {
        assert_eq!(CheckedLayout::extent_fit(3, 20, 8, 8), Some((8, 16)));
        assert_eq!(CheckedLayout::extent_fit(3, 12, 8, 8), None);
        assert_eq!(CheckedLayout::extent_fit(3, 20, 0, 8), None);
        assert_eq!(CheckedLayout::extent_fit(3, 20, 8, 3), None);
        assert_eq!(CheckedLayout::extent_fit(usize::MAX, 1, 1, 1), None);
        assert_eq!(CheckedLayout::extent_fit(usize::MAX - 2, 1, 1, 2), None);
    }

    #[test]
    fn from_size_align_rejects_invalid_alignment() {
        assert!(CheckedLayout::from_size_align(16, 0).is_none());
        assert!(CheckedLayout::from_size_align(16, 3).is_none());
        assert!(CheckedLayout::from_size_align(16, 64).is_some());
    }

    #[test]
    fn padded_size_charges_internal_padding() {
        assert_eq!(
            CheckedLayout::from_size_align(9, 8).unwrap().padded_size(),
            16
        );
        assert_eq!(
            CheckedLayout::from_size_align(16, 8).unwrap().padded_size(),
            16
        );
        assert_eq!(
            CheckedLayout::from_size_align(0, 8).unwrap().padded_size(),
            0
        );
    }

    #[test]
    fn align_up_matches_baseline_without_false_overflow() {
        assert_eq!(CheckedLayout::align_up(9, 8), Some(16));
        assert_eq!(CheckedLayout::align_up(16, 8), Some(16));
        assert_eq!(CheckedLayout::align_up(usize::MAX, 1), Some(usize::MAX));
        assert_eq!(CheckedLayout::align_up(usize::MAX, 2), None);
        assert_eq!(CheckedLayout::align_up(1, 0), None);
        assert_eq!(CheckedLayout::align_up(1, 3), None);
    }

    #[test]
    fn checked_range_rejects_out_of_bounds() {
        assert_eq!(CheckedLayout::checked_range(100, 50, 200), Some((100, 150)));
        assert_eq!(CheckedLayout::checked_range(100, 101, 200), None);
        assert_eq!(
            CheckedLayout::checked_range(usize::MAX, 1, usize::MAX),
            None
        );
    }
}
