//! Segmented byte streams.
//!
//! Logical byte sequence backed by doubly-linked `StreamSegment` buffers
//! charged completely to `PageRoot` via `SlotTable<RawOwned<..>>` and
//! `RawAllocation`. All structural mutations prepare staging segments before
//! publishing so any capacity or backend failure preserves the existing byte
//! sequence unchanged. Reads and disjoint overwrites validate mapping stability
//! and coordinate through `CoordEngine` byte-range effects.

use std::fmt;
use std::ptr::NonNull;

use crate::Error;
use crate::backend::{RawAllocation, RawOwned, StagedRawAllocation, StagedRawOwned};
use crate::identity::InstanceId;
use crate::layout::CheckedLayout;
use crate::resource::PageRoot;
use crate::slab::{FANOUT, SlotKey, SlotTable};

const SEGMENT_SIZE: usize = 256;

mod stream_bridge {
    #![allow(unsafe_code)]

    use std::ptr::NonNull;

    use crate::backend::{
        raw_fill_bytes, raw_read_bytes, raw_shift_within, raw_write_bytes_disjoint,
    };

    pub(super) fn read_segment_bytes(ptr: NonNull<u8>, cap: usize, off: usize, dst: &mut [u8]) {
        // SAFETY: `StreamEngine` checks `[off, off + dst.len()) <= len <= cap`
        // while `CoordEngine` / lock ensures no conflicting concurrent write on this range.
        unsafe { raw_read_bytes(ptr, cap, off, dst) };
    }

    pub(super) fn write_segment_bytes_disjoint(
        ptr: NonNull<u8>,
        cap: usize,
        off: usize,
        src: &[u8],
    ) {
        // SAFETY: `StreamEngine` checks `[off, off + src.len()) <= cap` and
        // `CoordEngine::EffectAccess::ByteRangeWrite` / lock guarantees range exclusion.
        unsafe { raw_write_bytes_disjoint(ptr, cap, off, src) };
    }

    pub(super) fn fill_segment_bytes(
        ptr: NonNull<u8>,
        cap: usize,
        off: usize,
        len: usize,
        fill: u8,
    ) {
        // SAFETY: caller holds exclusive structural write access to this newly staged segment.
        unsafe { raw_fill_bytes(ptr, cap, off, len, fill) };
    }

    pub(super) fn shift_segment_bytes(
        ptr: NonNull<u8>,
        cap: usize,
        dst_off: usize,
        src_off: usize,
        count: usize,
    ) {
        // SAFETY: caller holds exclusive structural write access to `StreamEngine`.
        unsafe { raw_shift_within(ptr, cap, dst_off, src_off, count) };
    }
}

/// Generational handle to a PACE segmented byte stream.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct StreamId {
    pub(crate) instance: InstanceId,
    pub(crate) slot: SlotKey,
}

impl fmt::Debug for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamId")
            .field("instance", &self.instance.raw())
            .field("index", &self.slot.index)
            .field("generation", &self.slot.generation)
            .finish()
    }
}

struct StagedSegment<'r> {
    buf: StagedRawAllocation<'r>,
    meta: StagedRawOwned<'r, StreamSegment>,
}

struct StreamSegment {
    buf: Option<RawAllocation>,
    len: usize,
    cap: usize,
    prev: Option<SlotKey>,
    next: Option<SlotKey>,
}

impl StreamSegment {
    fn ptr(&self) -> NonNull<u8> {
        self.buf.as_ref().expect("segment backing allocated").ptr()
    }

    fn free_backing(&mut self, root: &PageRoot) {
        if let Some(raw) = self.buf.take() {
            root.backend().deallocate_raw(root.ledger(), raw);
        }
        self.len = 0;
        self.cap = 0;
    }
}

pub(crate) struct StreamDescriptor {
    head: Option<SlotKey>,
    tail: Option<SlotKey>,
    len: usize,
}

pub(crate) struct Overwrite<'a> {
    engine: &'a StreamEngine,
    head: Option<SlotKey>,
    offset: usize,
    src: &'a [u8],
}

#[cfg(test)]
thread_local! {
    /// B14 test hook: when set on this thread, `Overwrite::execute`
    /// panics (after signalling via `OVERWRITE_COMPETITOR_READY`).
    pub(crate) static OVERWRITE_TEST_PANIC: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(crate) static OVERWRITE_COMPETITOR_READY: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

impl Overwrite<'_> {
    pub(crate) fn execute(self) {
        #[cfg(test)]
        if OVERWRITE_TEST_PANIC.with(|c| c.get()) {
            OVERWRITE_TEST_PANIC.with(|c| c.set(false));
            while !OVERWRITE_COMPETITOR_READY.load(std::sync::atomic::Ordering::SeqCst) {
                std::thread::yield_now();
            }
            panic!("B14 injected overwrite panic");
        }
        let mut cursor = self.head;
        let mut skip = self.offset;
        let mut remaining = self.src;
        while !remaining.is_empty() {
            let key = cursor.expect("validated range has backing");
            let segment = self.engine.segments.get(key).expect("segment exists").get();
            if skip < segment.len {
                let len = remaining.len().min(segment.len - skip);
                let (bytes, rest) = remaining.split_at(len);
                stream_bridge::write_segment_bytes_disjoint(
                    segment.ptr(),
                    segment.cap,
                    skip,
                    bytes,
                );
                remaining = rest;
            }
            skip = skip.saturating_sub(segment.len);
            cursor = segment.next;
        }
    }
}

pub(crate) struct StreamEngine {
    streams: SlotTable<RawOwned<StreamDescriptor>>,
    segments: SlotTable<RawOwned<StreamSegment>>,
}

impl StreamEngine {
    pub(crate) fn new() -> Self {
        Self {
            streams: SlotTable::new(),
            segments: SlotTable::new(),
        }
    }

    pub(crate) fn stream_count(&self) -> usize {
        self.streams.len()
    }

    fn validate_stream(
        &self,
        instance: InstanceId,
        id: StreamId,
    ) -> Result<&StreamDescriptor, Error> {
        if id.instance == InstanceId::unset() {
            return Err(Error::InvalidInstance);
        }
        if id.instance != instance {
            return Err(Error::CrossInstance);
        }
        self.streams
            .get(id.slot)
            .map(|d| d.get())
            .ok_or(Error::StaleGeneration)
    }

    pub(crate) fn create_stream(
        &mut self,
        root: &PageRoot,
        instance: InstanceId,
    ) -> Result<StreamId, Error> {
        let mut staged_slot = self.streams.prepare(root, 1)?;
        let staged_desc = StagedRawOwned::allocate(
            root,
            StreamDescriptor {
                head: None,
                tail: None,
                len: 0,
            },
        )
        .map_err(|(e, _)| e)?;
        let slot = self
            .streams
            .commit_one(&mut staged_slot, staged_desc.commit());
        Ok(StreamId { instance, slot })
    }

    pub(crate) fn stream_len(&self, instance: InstanceId, id: StreamId) -> Result<usize, Error> {
        Ok(self.validate_stream(instance, id)?.len)
    }

    /// Reads exact `dst.len()` bytes starting at `offset` into `dst`.
    /// On error (bounds, stale ID), leaves `dst` unmodified.
    pub(crate) fn read(
        &self,
        instance: InstanceId,
        id: StreamId,
        offset: usize,
        dst: &mut [u8],
    ) -> Result<(), Error> {
        let desc = self.validate_stream(instance, id)?;
        let end = offset.checked_add(dst.len()).ok_or(Error::LayoutInvalid {
            detail: "stream read range overflow",
        })?;
        if end > desc.len {
            return Err(Error::LayoutInvalid {
                detail: "stream read out of bounds",
            });
        }
        if dst.is_empty() {
            return Ok(());
        }

        let mut cur = desc.head;
        let mut stream_pos = 0usize;
        let mut copied = 0usize;
        while let Some(seg_slot) = cur {
            let seg = self
                .segments
                .get(seg_slot)
                .expect("stream segment exists")
                .get();
            let seg_end = stream_pos + seg.len;
            if seg_end > offset && copied < dst.len() {
                let start_in_seg = offset.saturating_sub(stream_pos);
                let avail = seg.len - start_in_seg;
                let take = avail.min(dst.len() - copied);
                stream_bridge::read_segment_bytes(
                    seg.ptr(),
                    seg.cap,
                    start_in_seg,
                    &mut dst[copied..copied + take],
                );
                copied += take;
                if copied == dst.len() {
                    break;
                }
            }
            stream_pos = seg_end;
            cur = seg.next;
        }
        debug_assert_eq!(copied, dst.len());
        Ok(())
    }

    /// The engine borrow keeps the mapping stable; callers hold write permission for the range.
    pub(crate) fn prepare_overwrite<'a>(
        &'a self,
        instance: InstanceId,
        id: StreamId,
        offset: usize,
        src: &'a [u8],
    ) -> Result<Overwrite<'a>, Error> {
        let desc = self.validate_stream(instance, id)?;
        let end = offset.checked_add(src.len()).ok_or(Error::LayoutInvalid {
            detail: "stream overwrite range overflow",
        })?;
        if end > desc.len {
            return Err(Error::LayoutInvalid {
                detail: "stream overwrite out of bounds",
            });
        }
        Ok(Overwrite {
            engine: self,
            head: desc.head,
            offset,
            src,
        })
    }

    pub(crate) fn overwrite(
        &self,
        instance: InstanceId,
        id: StreamId,
        offset: usize,
        src: &[u8],
    ) -> Result<(), Error> {
        self.prepare_overwrite(instance, id, offset, src)?.execute();
        Ok(())
    }

    fn alloc_staged_segment<'r>(
        root: &'r PageRoot,
        cap: usize,
        init_bytes: Option<&[u8]>,
        fill: Option<u8>,
        fill_len: usize,
    ) -> Result<StagedSegment<'r>, Error> {
        let layout = CheckedLayout::from_size_align(cap, 1).ok_or(Error::LayoutInvalid {
            detail: "invalid stream segment layout",
        })?;
        let staged_buf = StagedRawAllocation::allocate(root, layout)?;
        let len = if let Some(data) = init_bytes {
            debug_assert!(data.len() <= cap);
            stream_bridge::write_segment_bytes_disjoint(staged_buf.ptr(), cap, 0, data);
            data.len()
        } else if let Some(byte) = fill {
            debug_assert!(fill_len <= cap);
            stream_bridge::fill_segment_bytes(staged_buf.ptr(), cap, 0, fill_len, byte);
            fill_len
        } else {
            0
        };
        let meta = StagedRawOwned::allocate(
            root,
            StreamSegment {
                buf: None,
                len,
                cap,
                prev: None,
                next: None,
            },
        )
        .map_err(|(e, _)| e)?;
        Ok(StagedSegment {
            buf: staged_buf,
            meta,
        })
    }

    /// Appends `src` atomically. Prepares any new segments before touching existing
    /// tail slack so failure preserves exact pre-call stream bytes.
    pub(crate) fn append(
        &mut self,
        root: &PageRoot,
        instance: InstanceId,
        id: StreamId,
        src: &[u8],
    ) -> Result<(), Error> {
        let (tail_slot, cur_len, tail_slack) = {
            let desc = self.validate_stream(instance, id)?;
            let _ = desc
                .len
                .checked_add(src.len())
                .ok_or(Error::LayoutInvalid {
                    detail: "stream length overflow",
                })?;
            let slack = desc.tail.map_or(0, |t| {
                let s = self.segments.get(t).expect("tail exists").get();
                s.cap - s.len
            });
            (desc.tail, desc.len, slack)
        };
        if src.is_empty() {
            return Ok(());
        }

        let copy_to_tail = src.len().min(tail_slack);
        let rem = &src[copy_to_tail..];

        // At most FANOUT segments (resize cap dynamically above SEGMENT_SIZE if rem > FANOUT*SEGMENT_SIZE).
        let (n_new, seg_cap) = if rem.is_empty() {
            (0usize, 0usize)
        } else {
            let cap = SEGMENT_SIZE.max(rem.len().div_ceil(FANOUT));
            let n = rem.len().div_ceil(cap);
            (n, cap)
        };

        let mut staged_slots = if n_new > 0 {
            Some(self.segments.prepare(root, n_new)?)
        } else {
            None
        };
        let mut staged_segs: [Option<StagedSegment<'_>>; FANOUT] = std::array::from_fn(|_| None);
        let mut pos = 0usize;
        for (i, item) in staged_segs[..n_new].iter_mut().enumerate() {
            let chunk_len = if i + 1 == n_new {
                rem.len() - pos
            } else {
                seg_cap.min(rem.len() - pos)
            };
            let chunk = &rem[pos..pos + chunk_len];
            pos += chunk_len;
            *item = Some(Self::alloc_staged_segment(
                root,
                seg_cap,
                Some(chunk),
                None,
                0,
            )?);
        }

        // Infallible commit phase.
        if copy_to_tail > 0
            && let Some(t_slot) = tail_slot
        {
            let tail_seg = self
                .segments
                .get_mut(t_slot)
                .expect("tail exists")
                .get_mut();
            stream_bridge::write_segment_bytes_disjoint(
                tail_seg.ptr(),
                tail_seg.cap,
                tail_seg.len,
                &src[..copy_to_tail],
            );
            tail_seg.len += copy_to_tail;
        }

        let mut prev_slot = tail_slot;
        let mut first_new = None;
        if let Some(ref mut slots_tok) = staged_slots {
            for item in staged_segs[..n_new].iter_mut() {
                let mut staged_seg = item.take().expect("staged segment");
                staged_seg.meta.get_mut().prev = prev_slot;
                staged_seg.meta.get_mut().buf = Some(staged_seg.buf.commit());
                let new_slot = self
                    .segments
                    .commit_one(slots_tok, staged_seg.meta.commit());
                if first_new.is_none() {
                    first_new = Some(new_slot);
                }
                if let Some(p) = prev_slot {
                    self.segments.get_mut(p).unwrap().get_mut().next = Some(new_slot);
                }
                prev_slot = Some(new_slot);
            }
        }

        let desc = self.streams.get_mut(id.slot).unwrap().get_mut();
        if desc.head.is_none() {
            desc.head = first_new;
        }
        if prev_slot.is_some() {
            desc.tail = prev_slot;
        }
        desc.len = cur_len + src.len();
        Ok(())
    }

    /// Inserts `src` at byte `offset` (`offset <= len`). Preserves exact sequence on failure.
    pub(crate) fn insert(
        &mut self,
        root: &PageRoot,
        instance: InstanceId,
        id: StreamId,
        offset: usize,
        src: &[u8],
    ) -> Result<(), Error> {
        let (cur_len, head_slot) = {
            let desc = self.validate_stream(instance, id)?;
            if offset > desc.len {
                return Err(Error::LayoutInvalid {
                    detail: "stream insert offset out of bounds",
                });
            }
            let _ = desc
                .len
                .checked_add(src.len())
                .ok_or(Error::LayoutInvalid {
                    detail: "stream length overflow",
                })?;
            (desc.len, desc.head)
        };
        if src.is_empty() {
            return Ok(());
        }
        if offset == cur_len {
            return self.append(root, instance, id, src);
        }

        // Locate segment containing `offset`.
        let mut cur = head_slot;
        let mut stream_pos = 0usize;
        let mut target_seg = None;
        let mut off_in_seg = 0usize;
        while let Some(seg_slot) = cur {
            let seg = self.segments.get(seg_slot).unwrap().get();
            let seg_end = stream_pos + seg.len;
            if offset < seg_end || (offset == stream_pos && seg.len == 0) {
                target_seg = Some(seg_slot);
                off_in_seg = offset - stream_pos;
                break;
            }
            stream_pos = seg_end;
            cur = seg.next;
        }
        let target_slot = target_seg.expect("target segment found for offset < len");

        // Reserve at most 7 segments for `src` + 1 right-split segment if `off_in_seg > 0` (`<= FANOUT = 8`).
        let (target_prev, target_next, target_ptr, target_cap, target_len) = {
            let s = self.segments.get(target_slot).unwrap().get();
            (s.prev, s.next, s.ptr(), s.cap, s.len)
        };
        let need_split = off_in_seg > 0;
        let max_src_segs = if need_split { FANOUT - 1 } else { FANOUT };
        let src_cap = SEGMENT_SIZE.max(src.len().div_ceil(max_src_segs));
        let n_src = src.len().div_ceil(src_cap);
        let total_new = n_src + usize::from(need_split);

        let mut staged_slots = self.segments.prepare(root, total_new)?;
        let mut staged_segs: [Option<StagedSegment<'_>>; FANOUT] = std::array::from_fn(|_| None);
        let mut pos = 0usize;
        for (i, item) in staged_segs[..n_src].iter_mut().enumerate() {
            let chunk_len = if i + 1 == n_src {
                src.len() - pos
            } else {
                src_cap.min(src.len() - pos)
            };
            let chunk = &src[pos..pos + chunk_len];
            pos += chunk_len;
            *item = Some(Self::alloc_staged_segment(
                root,
                src_cap,
                Some(chunk),
                None,
                0,
            )?);
        }

        if need_split {
            let right_len = target_len - off_in_seg;
            let right_cap = right_len.max(SEGMENT_SIZE);
            let right_staged =
                Self::alloc_staged_segment(root, right_cap, None, Some(0), right_len)?;
            // Copy tail of split segment into newly staged right segment.
            let mut tmp = [0u8; 256];
            let mut copied = 0usize;
            while copied < right_len {
                let take = (right_len - copied).min(tmp.len());
                stream_bridge::read_segment_bytes(
                    target_ptr,
                    target_cap,
                    off_in_seg + copied,
                    &mut tmp[..take],
                );
                stream_bridge::write_segment_bytes_disjoint(
                    right_staged.buf.ptr(),
                    right_cap,
                    copied,
                    &tmp[..take],
                );
                copied += take;
            }
            staged_segs[n_src] = Some(right_staged);
        }

        // Infallible relink commit.
        let mut chain_first = None;
        let mut chain_prev = if need_split {
            Some(target_slot)
        } else {
            target_prev
        };
        for item in staged_segs[..total_new].iter_mut() {
            let mut seg = item.take().expect("staged segment");
            seg.meta.get_mut().prev = chain_prev;
            seg.meta.get_mut().buf = Some(seg.buf.commit());
            let new_slot = self
                .segments
                .commit_one(&mut staged_slots, seg.meta.commit());
            if chain_first.is_none() {
                chain_first = Some(new_slot);
            }
            if let Some(p) = chain_prev
                && !(need_split && p == target_slot)
            {
                self.segments.get_mut(p).unwrap().get_mut().next = Some(new_slot);
            }
            chain_prev = Some(new_slot);
        }
        let chain_last = chain_prev.expect("at least one new segment committed");

        let desc_slot = id.slot;
        if need_split {
            // Link `target_slot (truncated to off_in_seg) -> chain_first .. chain_last -> target_next`.
            let left = self.segments.get_mut(target_slot).unwrap().get_mut();
            left.len = off_in_seg;
            left.next = chain_first;
            let last_mut = self.segments.get_mut(chain_last).unwrap().get_mut();
            last_mut.next = target_next;
            if let Some(tn) = target_next {
                self.segments.get_mut(tn).unwrap().get_mut().prev = Some(chain_last);
            } else {
                self.streams.get_mut(desc_slot).unwrap().get_mut().tail = Some(chain_last);
            }
        } else {
            // Link `target_prev -> chain_first .. chain_last -> target_slot`.
            if let Some(tp) = target_prev {
                self.segments.get_mut(tp).unwrap().get_mut().next = chain_first;
            } else {
                self.streams.get_mut(desc_slot).unwrap().get_mut().head = chain_first;
            }
            self.segments.get_mut(chain_last).unwrap().get_mut().next = Some(target_slot);
            self.segments.get_mut(target_slot).unwrap().get_mut().prev = Some(chain_last);
        }

        let desc = self.streams.get_mut(desc_slot).unwrap().get_mut();
        desc.len = cur_len + src.len();
        Ok(())
    }

    /// Removes `len` bytes starting at `offset` cleanly without allocating.
    pub(crate) fn remove(
        &mut self,
        root: &PageRoot,
        instance: InstanceId,
        id: StreamId,
        offset: usize,
        len: usize,
    ) -> Result<(), Error> {
        let (head_slot, cur_len) = {
            let desc = self.validate_stream(instance, id)?;
            let end = offset.checked_add(len).ok_or(Error::LayoutInvalid {
                detail: "stream remove range overflow",
            })?;
            if end > desc.len {
                return Err(Error::LayoutInvalid {
                    detail: "stream remove out of bounds",
                });
            }
            (desc.head, desc.len)
        };
        if len == 0 {
            return Ok(());
        }

        let del_end = offset + len;
        let mut cur = head_slot;
        let mut stream_pos = 0usize;

        while let Some(seg_slot) = cur {
            let (seg_len, seg_cap, seg_ptr, seg_prev, seg_next) = {
                let s = self.segments.get(seg_slot).unwrap().get();
                (s.len, s.cap, s.ptr(), s.prev, s.next)
            };
            let seg_end = stream_pos + seg_len;
            cur = seg_next;

            if seg_end <= offset {
                stream_pos = seg_end;
                continue;
            }
            if stream_pos >= del_end {
                break;
            }

            let cut_start = offset.saturating_sub(stream_pos);
            let cut_end = (del_end - stream_pos).min(seg_len);
            let cut_len = cut_end - cut_start;
            if cut_len == seg_len {
                // Entire segment removed: unlink and free zero-alloc.
                if let Some(p) = seg_prev {
                    self.segments.get_mut(p).unwrap().get_mut().next = seg_next;
                } else {
                    self.streams.get_mut(id.slot).unwrap().get_mut().head = seg_next;
                }
                if let Some(n) = seg_next {
                    self.segments.get_mut(n).unwrap().get_mut().prev = seg_prev;
                } else {
                    self.streams.get_mut(id.slot).unwrap().get_mut().tail = seg_prev;
                }
                if let Some(mut raw_seg) = self.segments.remove(seg_slot) {
                    raw_seg.get_mut().free_backing(root);
                    raw_seg.drop_and_free(root.backend(), root.ledger());
                }
            } else {
                // Partial cut inside segment: shift suffix [cut_end..seg_len] left to `cut_start`.
                let move_count = seg_len - cut_end;
                if move_count > 0 {
                    stream_bridge::shift_segment_bytes(
                        seg_ptr, seg_cap, cut_start, cut_end, move_count,
                    );
                }
                self.segments.get_mut(seg_slot).unwrap().get_mut().len = seg_len - cut_len;
            }

            stream_pos = seg_end;
        }

        let desc = self.streams.get_mut(id.slot).unwrap().get_mut();
        desc.len = cur_len - len;
        if self.segments.len() == 0 {
            self.segments.teardown(root);
        }
        Ok(())
    }

    /// Resizes a stream explicitly. Grow prepares segments atomically;
    /// shrink frees excess tail bytes cleanly without allocating.
    pub(crate) fn resize(
        &mut self,
        root: &PageRoot,
        instance: InstanceId,
        id: StreamId,
        new_len: usize,
        fill: u8,
    ) -> Result<(), Error> {
        let cur_len = self.stream_len(instance, id)?;
        if new_len == cur_len {
            return Ok(());
        }
        if new_len < cur_len {
            return self.remove(root, instance, id, new_len, cur_len - new_len);
        }

        let add = new_len - cur_len;
        let tail_slot = self.streams.get(id.slot).unwrap().get().tail;
        let tail_slack = tail_slot.map_or(0, |t| {
            let s = self.segments.get(t).unwrap().get();
            s.cap - s.len
        });
        let fill_in_tail = add.min(tail_slack);
        let rem = add - fill_in_tail;

        let (n_new, seg_cap) = if rem == 0 {
            (0usize, 0usize)
        } else {
            let cap = SEGMENT_SIZE.max(rem.div_ceil(FANOUT));
            let n = rem.div_ceil(cap);
            (n, cap)
        };

        let mut staged_slots = if n_new > 0 {
            Some(self.segments.prepare(root, n_new)?)
        } else {
            None
        };
        let mut staged_segs: [Option<StagedSegment<'_>>; FANOUT] = std::array::from_fn(|_| None);
        let mut written = 0usize;
        for (i, item) in staged_segs[..n_new].iter_mut().enumerate() {
            let chunk_len = if i + 1 == n_new {
                rem - written
            } else {
                seg_cap.min(rem - written)
            };
            written += chunk_len;
            *item = Some(Self::alloc_staged_segment(
                root,
                seg_cap,
                None,
                Some(fill),
                chunk_len,
            )?);
        }

        if fill_in_tail > 0
            && let Some(t_slot) = tail_slot
        {
            let tail_seg = self.segments.get_mut(t_slot).unwrap().get_mut();
            stream_bridge::fill_segment_bytes(
                tail_seg.ptr(),
                tail_seg.cap,
                tail_seg.len,
                fill_in_tail,
                fill,
            );
            tail_seg.len += fill_in_tail;
        }

        let mut prev_slot = tail_slot;
        let mut first_new = None;
        if let Some(ref mut slots_tok) = staged_slots {
            for item in staged_segs[..n_new].iter_mut() {
                let mut seg = item.take().expect("staged segment");
                seg.meta.get_mut().prev = prev_slot;
                seg.meta.get_mut().buf = Some(seg.buf.commit());
                let new_slot = self.segments.commit_one(slots_tok, seg.meta.commit());
                if first_new.is_none() {
                    first_new = Some(new_slot);
                }
                if let Some(p) = prev_slot {
                    self.segments.get_mut(p).unwrap().get_mut().next = Some(new_slot);
                }
                prev_slot = Some(new_slot);
            }
        }

        let desc = self.streams.get_mut(id.slot).unwrap().get_mut();
        if desc.head.is_none() {
            desc.head = first_new;
        }
        if prev_slot.is_some() {
            desc.tail = prev_slot;
        }
        desc.len = new_len;
        Ok(())
    }

    pub(crate) fn close_stream(
        &mut self,
        root: &PageRoot,
        instance: InstanceId,
        id: StreamId,
    ) -> Result<(), Error> {
        let head = {
            let desc = self.validate_stream(instance, id)?;
            desc.head
        };
        let mut cur = head;
        while let Some(seg_slot) = cur {
            if let Some(mut raw_seg) = self.segments.remove(seg_slot) {
                cur = raw_seg.get().next;
                raw_seg.get_mut().free_backing(root);
                raw_seg.drop_and_free(root.backend(), root.ledger());
            } else {
                break;
            }
        }
        if let Some(raw_desc) = self.streams.remove(id.slot) {
            raw_desc.drop_and_free(root.backend(), root.ledger());
        }
        if self.segments.len() == 0 {
            self.segments.teardown(root);
        }
        if self.streams.len() == 0 {
            self.streams.teardown(root);
        }
        Ok(())
    }

    pub(crate) fn teardown(&mut self, root: &PageRoot) {
        self.segments.teardown_with(root, |mut s| {
            s.get_mut().free_backing(root);
            s.drop_and_free(root.backend(), root.ledger());
        });
        self.streams
            .teardown_with(root, |d| d.drop_and_free(root.backend(), root.ledger()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::Instance;

    #[test]
    fn stream_oracle_matches_vec_across_append_overwrite_insert_remove_resize_and_faults() {
        let root = PageRoot::new(128 * 1024);
        let inst = Instance::new().issue().unwrap();
        let mut engine = StreamEngine::new();
        let sid = engine.create_stream(&root, inst).unwrap();
        let mut oracle = Vec::<u8>::new();

        // Append multi-segment payload (> 256 bytes).
        let payload: Vec<u8> = (0..600usize).map(|i| (i % 251) as u8).collect();
        engine.append(&root, inst, sid, &payload).unwrap();
        oracle.extend_from_slice(&payload);
        assert_eq!(engine.stream_len(inst, sid).unwrap(), oracle.len());

        // Overwrite spanning segment boundaries.
        let patch = vec![0xAAu8; 100];
        engine.overwrite(inst, sid, 210, &patch).unwrap();
        oracle[210..310].copy_from_slice(&patch);

        // Insert in middle (exercises segment split).
        let ins = b"HELLO_STREAM_WORLD";
        engine.insert(&root, inst, sid, 150, ins).unwrap();
        oracle.splice(150..150, ins.iter().copied());

        // Remove spanning middle segments.
        engine.remove(&root, inst, sid, 140, 220).unwrap();
        oracle.drain(140..360);

        // Resize grow + shrink.
        engine
            .resize(&root, inst, sid, oracle.len() + 130, 0x55)
            .unwrap();
        oracle.resize(oracle.len() + 130, 0x55);
        engine.resize(&root, inst, sid, 200, 0).unwrap();
        oracle.truncate(200);

        // Read back full stream and compare byte-for-byte with oracle.
        let mut actual = vec![0u8; oracle.len()];
        engine.read(inst, sid, 0, &mut actual).unwrap();
        assert_eq!(actual, oracle);

        // Out-of-bounds read preserves caller buffer cleanly.
        let mut guard_buf = [0xFFu8; 16];
        assert!(engine.read(inst, sid, 195, &mut guard_buf).is_err());
        assert_eq!(guard_buf, [0xFFu8; 16]);

        // Fault injection during insert preserves stream sequence and rolls back new allocations cleanly.
        let pre_charged = root.charged();
        for step in 1..=6 {
            root.fail_after(step);
            let err = engine
                .insert(&root, inst, sid, 50, &[9u8; 400])
                .unwrap_err();
            assert_eq!(err, Error::BackendFailure);
            assert_eq!(root.charged(), pre_charged);
            let mut verify = vec![0u8; oracle.len()];
            engine.read(inst, sid, 0, &mut verify).unwrap();
            assert_eq!(verify, oracle);
        }

        engine.close_stream(&root, inst, sid).unwrap();
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn create_stream_faults_preserve_existing_and_retry_at_leaf_boundaries() {
        // every backend allocation step of stream creation,
        // first stream, the 9th (new leaf), the 65th (branch
        // promotion), and descriptor-only creation reusing a freed
        // slot, must fail without mutating existing streams or
        // charges, and the retry must succeed.
        fn fixture(
            n: usize,
        ) -> (
            PageRoot,
            StreamEngine,
            crate::identity::InstanceId,
            Vec<StreamId>,
        ) {
            let root = PageRoot::new(256 * 1024);
            let inst = Instance::new().issue().unwrap();
            let mut engine = StreamEngine::new();
            let mut ids = Vec::new();
            for _ in 0..n {
                ids.push(engine.create_stream(&root, inst).unwrap());
            }
            (root, engine, inst, ids)
        }
        fn probe_delta(n: usize) -> usize {
            let (root, mut engine, inst, ids) = fixture(n);
            let before = root.backend_calls();
            let created = engine.create_stream(&root, inst).unwrap();
            let delta = root.backend_calls() - before;
            // H01 teardown: close everything so nothing is retained.
            engine.close_stream(&root, inst, created).unwrap();
            for &id in &ids {
                engine.close_stream(&root, inst, id).unwrap();
            }
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
            delta
        }

        for n in [0usize, 8, 64] {
            let delta = probe_delta(n);
            assert!(delta >= 1, "creation at {n} must allocate");
            for step in 1..=delta {
                let (root, mut engine, inst, ids) = fixture(n);
                let before = (root.charged(), root.outstanding());
                root.fail_after(step);
                assert_eq!(
                    engine.create_stream(&root, inst),
                    Err(Error::BackendFailure),
                    "n={n} step {step}"
                );
                assert_eq!(
                    (root.charged(), root.outstanding()),
                    before,
                    "n={n} step {step}"
                );
                for &id in &ids {
                    assert_eq!(engine.stream_len(inst, id).unwrap(), 0);
                }
                let created = engine.create_stream(&root, inst).unwrap();
                assert_eq!(engine.stream_len(inst, created).unwrap(), 0);
                engine.close_stream(&root, inst, created).unwrap();
                for &id in &ids {
                    engine.close_stream(&root, inst, id).unwrap();
                }
                assert_eq!((root.charged(), root.outstanding()), (0, 0));
            }
        }

        // Free-list reuse: descriptor allocation is the only step.
        let delta = {
            let (root, mut engine, inst, ids) = fixture(1);
            engine.close_stream(&root, inst, ids[0]).unwrap();
            let before = root.backend_calls();
            let created = engine.create_stream(&root, inst).unwrap();
            let delta = root.backend_calls() - before;
            engine.close_stream(&root, inst, created).unwrap();
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
            delta
        };
        for step in 1..=delta {
            let (root, mut engine, inst, ids) = fixture(1);
            engine.close_stream(&root, inst, ids[0]).unwrap();
            let before = (root.charged(), root.outstanding());
            root.fail_after(step);
            assert_eq!(
                engine.create_stream(&root, inst),
                Err(Error::BackendFailure),
                "reuse step {step}"
            );
            assert_eq!((root.charged(), root.outstanding()), before);
            let created = engine.create_stream(&root, inst).unwrap();
            assert_ne!(created, ids[0]);
            assert_eq!(engine.stream_len(inst, created).unwrap(), 0);
            engine.close_stream(&root, inst, created).unwrap();
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }

    #[test]
    fn stream_append_resize_insert_faults_preserve_oracle() {
        // fault sweeps (probe-counted) for the remaining staged
        // stream mutations. Each fault must leave charges and bytes
        // exactly at the pre-operation oracle; retry then succeeds.
        fn fixture() -> (
            PageRoot,
            StreamEngine,
            crate::identity::InstanceId,
            StreamId,
            Vec<u8>,
        ) {
            let root = PageRoot::new(256 * 1024);
            let inst = Instance::new().issue().unwrap();
            let mut engine = StreamEngine::new();
            let sid = engine.create_stream(&root, inst).unwrap();
            let oracle: Vec<u8> = (0..600usize).map(|i| (i % 251) as u8).collect();
            engine.append(&root, inst, sid, &oracle).unwrap();
            (root, engine, inst, sid, oracle)
        }
        fn read_all(
            engine: &StreamEngine,
            inst: crate::identity::InstanceId,
            sid: StreamId,
            len: usize,
        ) -> Vec<u8> {
            let mut out = vec![0u8; len];
            engine.read(inst, sid, 0, &mut out).unwrap();
            out
        }

        // Append multi-segment.
        let payload: Vec<u8> = (0..600usize).map(|i| (i % 239) as u8).collect();
        let append_delta = {
            let (root, mut engine, inst, sid, _) = fixture();
            let before = root.backend_calls();
            engine.append(&root, inst, sid, &payload).unwrap();
            let delta = root.backend_calls() - before;
            engine.close_stream(&root, inst, sid).unwrap();
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
            delta
        };
        for step in 1..=append_delta {
            let (root, mut engine, inst, sid, oracle) = fixture();
            let before = (root.charged(), root.outstanding());
            root.fail_after(step);
            assert_eq!(
                engine.append(&root, inst, sid, &payload),
                Err(Error::BackendFailure),
                "append step {step}"
            );
            assert_eq!(
                (root.charged(), root.outstanding()),
                before,
                "append step {step}"
            );
            assert_eq!(read_all(&engine, inst, sid, oracle.len()), oracle);
            engine.append(&root, inst, sid, &payload).unwrap();
            let mut expected = oracle.clone();
            expected.extend_from_slice(&payload);
            assert_eq!(read_all(&engine, inst, sid, expected.len()), expected);
            engine.close_stream(&root, inst, sid).unwrap();
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }

        // Resize grow.
        let resize_delta = {
            let (root, mut engine, inst, sid, oracle) = fixture();
            let before = root.backend_calls();
            engine
                .resize(&root, inst, sid, oracle.len() + 500, 0x55)
                .unwrap();
            let delta = root.backend_calls() - before;
            engine.close_stream(&root, inst, sid).unwrap();
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
            delta
        };
        for step in 1..=resize_delta {
            let (root, mut engine, inst, sid, oracle) = fixture();
            let before = (root.charged(), root.outstanding());
            root.fail_after(step);
            assert_eq!(
                engine.resize(&root, inst, sid, oracle.len() + 500, 0x55),
                Err(Error::BackendFailure),
                "resize step {step}"
            );
            assert_eq!(
                (root.charged(), root.outstanding()),
                before,
                "resize step {step}"
            );
            assert_eq!(read_all(&engine, inst, sid, oracle.len()), oracle);
            engine
                .resize(&root, inst, sid, oracle.len() + 500, 0x55)
                .unwrap();
            let mut expected = oracle.clone();
            expected.resize(oracle.len() + 500, 0x55);
            assert_eq!(read_all(&engine, inst, sid, expected.len()), expected);
            engine.close_stream(&root, inst, sid).unwrap();
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }

        // Insert where the segment table crosses a leaf boundary
        // (9+ existing segments), so `prepare` allocations are swept.
        fn segment_fixture() -> (
            PageRoot,
            StreamEngine,
            crate::identity::InstanceId,
            StreamId,
            Vec<u8>,
        ) {
            let root = PageRoot::new(256 * 1024);
            let inst = Instance::new().issue().unwrap();
            let mut engine = StreamEngine::new();
            let sid = engine.create_stream(&root, inst).unwrap();
            let mut oracle = Vec::new();
            for chunk in 0..10u8 {
                let part = [chunk; 256];
                engine.append(&root, inst, sid, &part).unwrap();
                oracle.extend_from_slice(&part);
            }
            (root, engine, inst, sid, oracle)
        }
        let insert_delta = {
            let (root, mut engine, inst, sid, _) = segment_fixture();
            let before = root.backend_calls();
            engine.insert(&root, inst, sid, 100, &[7u8; 50]).unwrap();
            let delta = root.backend_calls() - before;
            engine.close_stream(&root, inst, sid).unwrap();
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
            delta
        };
        for step in 1..=insert_delta {
            let (root, mut engine, inst, sid, oracle) = segment_fixture();
            let before = (root.charged(), root.outstanding());
            root.fail_after(step);
            assert_eq!(
                engine.insert(&root, inst, sid, 100, &[7u8; 50]),
                Err(Error::BackendFailure),
                "insert step {step}"
            );
            assert_eq!(
                (root.charged(), root.outstanding()),
                before,
                "insert step {step}"
            );
            assert_eq!(read_all(&engine, inst, sid, oracle.len()), oracle);
            engine.insert(&root, inst, sid, 100, &[7u8; 50]).unwrap();
            let mut expected = oracle.clone();
            expected.splice(100..100, [7u8; 50].iter().copied());
            assert_eq!(read_all(&engine, inst, sid, expected.len()), expected);
            engine.close_stream(&root, inst, sid).unwrap();
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }
}
