use {
    super::{MAX_PREFIX, resliced_prefix},
    crate::{account::AccountMeta, filter::DataSlice, subscription::Names},
    bytes::{BufMut, Bytes},
    hydrant::journal::PayloadRef,
    hydrant_grpc::frames::{Head, Pieces},
    std::{iter, ops::Range},
};

pub struct Sliced<'p> {
    wire: PayloadRef<'p>,
    prefix_len: usize,
    data: Range<usize>,
    slice: &'p DataSlice,
    selected: usize,
}

pub struct Resliced<'n> {
    names: Names<'n>,
    prefix: [u8; MAX_PREFIX],
    prefix_len: usize,
}

impl<'p> Sliced<'p> {
    pub fn new(meta: &AccountMeta, wire: PayloadRef<'p>, slice: &'p DataSlice) -> Self {
        let data = meta.framed_data(wire.len());
        let selected = slice.selected_len(&wire.bytes()[data.clone()]);
        Self {
            wire,
            prefix_len: meta.prefix_len(),
            data,
            slice,
            selected,
        }
    }

    pub fn head<'n>(&self, names: Names<'n>) -> Resliced<'n> {
        let mut prefix = [0u8; MAX_PREFIX];
        let whole_prefix = &self.wire.bytes()[..self.prefix_len];
        let prefix_len = resliced_prefix(whole_prefix, self.data.len(), self.selected, &mut prefix);
        Resliced {
            names,
            prefix,
            prefix_len,
        }
    }

    fn data(&self) -> &'p [u8] {
        &self.wire.bytes()[self.data.clone()]
    }

    fn suffix(&self) -> &'p [u8] {
        &self.wire.bytes()[self.data.end..]
    }
}

impl Pieces for Sliced<'_> {
    fn len(&self) -> usize {
        self.selected + self.suffix().len()
    }

    fn copied(&self) -> impl Iterator<Item = &[u8]> {
        self.slice
            .parts(self.data())
            .chain(iter::once(self.suffix()))
    }

    fn shared(&self) -> Option<impl Iterator<Item = Bytes>> {
        let PayloadRef::Large(wire) = self.wire else {
            return None;
        };
        let suffix = wire.slice_ref(self.suffix());
        let data = self.slice.shared_parts(wire, self.data.clone());
        Some(data.chain(iter::once(suffix)))
    }
}

impl Head for Resliced<'_> {
    fn len(&self) -> usize {
        self.names.len() + self.prefix_len
    }

    fn put(&self, out: &mut impl BufMut) {
        self.names.put(out);
        out.put_slice(&self.prefix[..self.prefix_len]);
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            filter::AccountFilter,
            subscription::Subscription,
            tests::support::{GRPC_MESSAGE_HEADER as FRAME_HEADER_LEN, Update, account_at},
            wire::filter_name,
        },
        hydrant_grpc::frames::{Frames, Framing, HTTP2_FRAME_SIZE},
        std::{sync::Arc, task::Context, task::Poll, task::Waker},
    };

    fn named() -> Subscription {
        let filter = AccountFilter::unconstrained(filter_name("n"));
        Subscription::new(vec![Arc::new(filter)], DataSlice::whole())
    }

    fn drained<F: Framing>(frames: &mut F) -> Vec<Bytes> {
        let cx = Context::from_waker(Waker::noop());
        iter::from_fn(|| {
            loop {
                match frames.poll_take(&cx) {
                    Poll::Ready(taken) => return taken,
                    Poll::Pending => {}
                }
            }
        })
        .collect()
    }

    fn sliced<F: Framing + Default>(update: &Update, slice: &DataSlice) -> Vec<Bytes> {
        let mut frames = F::default();
        let event = update.event();
        let sliced = Sliced::new(&update.meta, update.payload(), slice);
        frames.push(
            sliced.head(Subscription::everything().names(1, &event)),
            sliced,
        );
        drained(&mut frames)
    }

    fn wire_suffix(update: &Update) -> &[u8] {
        update.meta.suffix(update.wire())
    }

    #[test]
    fn a_whole_account_is_framed_with_the_selected_names_in_front() {
        let (subscription, update) = (named(), account_at(7, 40));
        let mut frames = Frames::default();

        frames.push(subscription.names(1, &update.event()), update.payload());

        let chunk = frames.take().unwrap();
        let name = filter_name("n");
        assert_eq!(
            &chunk[..FRAME_HEADER_LEN],
            &[0, 0, 0, 0, (name.len() + update.wire().len()) as u8]
        );
        assert_eq!(
            &chunk[FRAME_HEADER_LEN..FRAME_HEADER_LEN + name.len()],
            &name[..]
        );
        assert_eq!(&chunk[FRAME_HEADER_LEN + name.len()..], &update.wire()[..]);
    }

    #[test]
    fn a_large_slice_copies_small_parts_and_shares_large_ones_in_order() {
        let update = account_at(7, 3 * HTTP2_FRAME_SIZE);
        let slice = DataSlice::from_ranges(vec![
            0..100,
            1_000..1_000 + HTTP2_FRAME_SIZE,
            40_000..40_007,
        ]);

        let chunks = sliced::<Frames>(&update, &slice);

        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[1].as_ptr(), update.data()[1_000..].as_ptr());
        let selected = 100 + HTTP2_FRAME_SIZE + 7;
        let mut prefix = [0u8; MAX_PREFIX];
        let whole_prefix = &update.wire()[..update.meta.prefix_len()];
        let prefix_len = resliced_prefix(whole_prefix, update.data().len(), selected, &mut prefix);
        let total = prefix_len + selected + wire_suffix(&update).len();
        assert_eq!(
            &chunks[0][..FRAME_HEADER_LEN],
            &[&[0u8][..], &(total as u32).to_be_bytes()].concat()[..]
        );
        assert_eq!(
            &chunks[0][FRAME_HEADER_LEN..FRAME_HEADER_LEN + prefix_len],
            &prefix[..prefix_len]
        );
        assert_eq!(
            &chunks[0][FRAME_HEADER_LEN + prefix_len..],
            &update.data()[..100]
        );
        assert!(chunks[2].starts_with(&update.data()[40_000..40_007]));
        assert!(chunks[2].ends_with(wire_suffix(&update)));
    }
}
