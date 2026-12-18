use {
    super::{Body, HeadStore, Held, LiveSegment, Placed, Slot, Writer},
    crate::journal::{
        HEAD_BATCH,
        draft::{Arena, Draft},
        large::{LargeBuf, LargePool},
        record::{Kind, Meta, Payload, Record},
    },
    std::sync::atomic::Ordering::Release,
};

/// How far below a reservation the lines it asks the processor for end: the arena fills downwards, so they are the lines of the drafts to come, asked for a draft or more before one is written to them.
const WARMED_AHEAD: usize = 512;
/// The most of the arena one reservation asks for. Below it a reservation asks for as much as it took, so a run of equal drafts asks for every line once.
const WARMED_SPAN: usize = 1024;

impl<M: Meta> Writer<M> {
    pub(super) fn has_room(&self, arena: usize) -> bool {
        let geometry = &self.geometry;
        self.open.as_ref().is_some_and(|open| {
            let slots = u64::from(open.records) + u64::from(open.reserved);
            slots < geometry.capacity
                && open.large < geometry.segment_bytes
                && (slots as usize + 1) * geometry.record_bytes + arena <= open.back
        })
    }

    #[inline]
    fn ensure_room(&mut self, arena: usize) {
        if !self.has_room(arena) {
            self.open_next();
        }
    }

    #[inline]
    pub(super) fn reserve(&mut self, bound: usize) -> Arena {
        self.ensure_room(bound);
        let open = self.open.as_mut().expect("an open segment");
        open.back -= bound;
        open.reserved += 1;
        let (slot, start) = (open.slot(), open.back);
        let ahead = start.saturating_sub(WARMED_AHEAD);
        self.journal.layout.pool[slot]
            .expect_writes(ahead.saturating_sub(bound.min(WARMED_SPAN))..ahead);
        let tracked = &mut self.drafts[slot];
        tracked.open += 1;
        Arena {
            slot: slot as u32,
            start: start as u32,
            epoch: tracked.epoch,
        }
    }

    pub(super) fn place(&mut self, draft: Draft) -> Option<Placed> {
        let (start, wire_len) = (draft.wire_start(), draft.wire_len());
        let Arena {
            slot,
            start: at,
            epoch,
        } = draft.arena;
        match draft.large {
            Some(buf) => {
                let buf = self.unboxed(buf);
                Some(self.place_large(buf, start, wire_len))
            }
            None if self.is_current(slot, epoch) => {
                self.drafts[slot as usize].open -= 1;
                let from = at as usize + start;
                let (payload, reserved) = match self.open.as_mut().filter(|open| open.slot == slot)
                {
                    Some(open) => {
                        open.reserved -= 1;
                        let inline = Payload::inline(from as u32, wire_len as u32);
                        (inline, Slot::Reserved)
                    }
                    None => (
                        self.relocate(slot as usize, from, wire_len),
                        Slot::Unreserved,
                    ),
                };
                Some(Placed {
                    body: Body::Inline(payload),
                    wire_len,
                    slot: reserved,
                })
            }
            None => None,
        }
    }

    fn place_large(&mut self, mut buf: LargeBuf, start: usize, wire_len: usize) -> Placed {
        buf.commit();
        self.ensure_room(0);
        let held = Held {
            class: buf.capacity(),
            at: buf.wire_offset(start).unwrap_or(0),
            start: start as u32,
            len: wire_len as u32,
            master: LargePool::hold(buf),
        };
        Placed {
            body: Body::Large(held),
            wire_len,
            slot: Slot::Unreserved,
        }
    }

    #[inline(never)]
    fn relocate(&mut self, from_slot: usize, from: usize, len: usize) -> Payload {
        #[cfg(test)]
        {
            self.relocations += 1;
        }
        // the draft is no longer counted open, so opening the next segment may recycle the one it lies in, and into the very slot: its bytes are carried out first
        let carried = !self.has_room(len);
        if carried {
            self.scratch.clear();
            // SAFETY: the draft was counted open until this commit and nothing was reaped since, so its segment is not recycled and only this thread writes the range
            let source = unsafe { self.journal.layout.pool[from_slot].inline(from, len) };
            self.scratch.extend_from_slice(source);
            self.open_next();
        }
        let open = self.open.as_mut().expect("an open segment");
        open.back -= len;
        let (to_slot, to) = (open.slot(), open.back);
        let pool = &self.journal.layout.pool;
        let source = match carried {
            true => &self.scratch[..len],
            // SAFETY: the open segment had room, so nothing was reaped since the draft was counted open: its segment is another one and is not recycled
            false => unsafe { pool[from_slot].inline(from, len) },
        };
        // SAFETY: `to..to + len` was just reserved in the open segment and no record or draft overlaps it
        let target = unsafe { pool[to_slot].arena_mut(to, len) };
        target.copy_from_slice(source);
        Payload::inline(to as u32, len as u32)
    }

    #[inline(always)]
    pub(super) fn append(&mut self, kind: Kind<M>, position: u64, body: Body, slot: Slot) {
        if slot == Slot::Unreserved {
            self.ensure_room(0);
        }
        let horizon = self.horizon;
        let layout = &self.journal.layout;
        let open = self.open.as_mut().expect("an open segment");
        let (payload, large) = open.stage(&layout.pool[open.slot()], body);
        // SAFETY: only the pump writes, and `records` is at or above head
        unsafe {
            layout.pool[open.slot()].write(
                open.records as usize,
                Record {
                    horizon,
                    position,
                    payload,
                    kind,
                },
            );
        }
        open.records += 1;
        open.large += large;
        open.last_horizon = horizon;
        if open.records == 1 {
            layout.first_horizon[layout.table_index(open.number)].store(horizon, Release);
        }
        let full = u64::from(open.records) >= self.geometry.capacity
            || open.large >= self.geometry.segment_bytes;
        self.large_live += large;
        self.large.landed(large);
        if full {
            self.seal_open();
        }
        self.unpublished += 1;
        if self.unpublished >= HEAD_BATCH
            || self.head_store == HeadStore::Due
            || self.journal.any_parked()
        {
            self.publish();
        }
    }

    pub(super) fn seal_open(&self) {
        let Some(open) = &self.open else { return };
        let layout = &self.journal.layout;
        if open.records == 0 {
            layout.first_horizon[layout.table_index(open.number)].store(self.horizon, Release);
        }
        layout.heads[open.slot()].seal(open.records);
    }

    #[inline(never)]
    fn open_next(&mut self) {
        self.seal_open();
        self.older.extend(self.open.take());
        self.make_room(0);
        let slot = self.take_free();
        let number = self.next_number;
        self.next_number += 1;
        let layout = &self.journal.layout;
        layout.heads[slot].open(number);
        layout.table[layout.table_index(number)].store(slot as u32, Release);
        self.open = Some(LiveSegment {
            number,
            slot: slot as u32,
            records: 0,
            larges: 0,
            reserved: 0,
            back: layout.segment_bytes,
            large: 0,
            last_horizon: self.horizon,
        });
    }
}
