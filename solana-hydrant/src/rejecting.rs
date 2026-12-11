use {
    crate::request::Rejected,
    crate::{
        account::AccountMeta, account_assembly::AccountReader, account_event::ACCOUNT_UPDATE_STREAM,
    },
    grpc_hydrant::metrics::Discarded,
    hydrant::{
        journal::{Sealed, Writer},
        pump::{Polled, Source, SourceState, SourceStats},
        ring::{ConnectError, Ring, RingDirs, Step, live_with},
    },
};

pub type RejectedUpdates = Discarded;

#[derive(Clone)]
pub struct Rejection {
    pub owners: Rejected,
    pub rejected: RejectedUpdates,
}

impl Rejection {
    pub fn commit(
        &self,
        read: Step<Sealed<AccountMeta>>,
        writer: &mut Writer<AccountMeta>,
    ) -> Polled {
        match read {
            Step::Event(sealed) if self.owners.contains(&sealed.meta().owner) => {
                writer.discard(sealed.into_draft());
                self.rejected.record();
                Polled::Progress
            }
            read => read.commit(writer),
        }
    }
}

pub struct RejectingReader {
    reader: AccountReader,
    rejection: Rejection,
}

impl Ring for RejectingReader {
    type Meta = AccountMeta;
    const LARGEST_DRAFT: usize = <AccountReader as Ring>::LARGEST_DRAFT;

    fn poll(&mut self, writer: &mut Writer<AccountMeta>) -> Polled {
        let read = AccountReader::poll(&mut self.reader, writer);
        self.rejection.commit(read, writer)
    }

    fn finish(&mut self, writer: &mut Writer<AccountMeta>) {
        self.reader
            .flush(writer, |read, writer| self.rejection.commit(read, writer));
    }

    fn state(&self) -> SourceState {
        AccountReader::state(&self.reader)
    }

    fn stats(&self) -> SourceStats {
        AccountReader::stats(&self.reader)
    }
}

pub fn live_rejecting(
    dirs: RingDirs,
    rejection: Rejection,
) -> Result<impl Source<Meta = AccountMeta>, ConnectError> {
    live_with(dirs, ACCOUNT_UPDATE_STREAM, move |dirs| {
        AccountReader::connect(dirs.clone()).map(|reader| RejectingReader {
            reader,
            rejection: rejection.clone(),
        })
    })
}
