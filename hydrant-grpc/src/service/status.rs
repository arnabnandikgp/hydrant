use {
    crate::protocol::Protocol,
    hydrant::{
        journal::{Cause, NO_COMPLETE_REPLAY},
        shard::{Close, Reason},
    },
    tonic::{Code, Status, metadata::MetadataValue},
};

fn describe<P: Protocol>(close: Close, from: Option<u64>) -> (Code, String) {
    match close.reason {
        Reason::Gap(Cause::PublisherGone) => (Code::DataLoss, P::PUBLISHER_GONE.into()),
        Reason::Gap(cause) => (
            Code::DataLoss,
            format!("stream gap ({})", cause_text::<P>(cause)),
        ),
        Reason::Lagged => (Code::Internal, "lagged to send an update".into()),
        Reason::Overrun => (Code::Internal, P::OVERRUN.into()),
        Reason::Incomplete => (Code::OutOfRange, not_available(from, close.resume)),
        Reason::Shutdown => (
            Code::Unavailable,
            "server is shutting down try again later".into(),
        ),
        Reason::SourceExhausted => (Code::Ok, String::new()),
        // a reason a later hydrant adds closes the stream without a text this version could word
        other => (Code::Unknown, format!("stream closed ({other:?})")),
    }
}

fn cause_text<P: Protocol>(cause: Cause) -> String {
    let events = P::EVENTS;
    match cause {
        Cause::Dropped { lane, events: lost } => {
            format!("Dropped {{ lane: {lane}, {events}: {lost} }}")
        }
        Cause::MissedBeforeAttach { lane, events: lost } => {
            format!("MissedBeforeAttach {{ lane: {lane}, {events}: {lost} }}")
        }
        other => format!("{other:?}"),
    }
}

fn not_available(from: Option<u64>, last_available: Option<u64>) -> String {
    let from = from.unwrap_or_default();
    match last_available {
        Some(last) if last != NO_COMPLETE_REPLAY => {
            format!("broadcast from {from} is not available, last available: {last}")
        }
        _ => format!("broadcast from {from} is not available"),
    }
}

pub fn request_read<P: Protocol>(status: Status) -> Status {
    let decoder_size_error = matches!(status.code(), Code::OutOfRange | Code::ResourceExhausted)
        && std::error::Error::source(&status).is_none();
    match decoder_size_error {
        true => {
            Status::resource_exhausted(format!("{} is too large: {}", P::REQUEST, status.message()))
        }
        false => Status::new(Code::Ok, String::new()),
    }
}

pub fn closed<P: Protocol>(close: Close, from: Option<u64>) -> Status {
    let (code, text) = describe::<P>(close, from);
    match close.resume {
        Some(NO_COMPLETE_REPLAY) if code != Code::Ok => {
            Status::new(code, format!("{text}, no replay is complete"))
        }
        Some(resume) if code != Code::Ok => {
            let resubscribe = format!("{text}, resubscribe with {} {resume}", P::FROM);
            let mut status = Status::new(code, resubscribe);
            status
                .metadata_mut()
                .insert(P::RESUME_HEADER, MetadataValue::from(resume));
            status
        }
        _ => Status::new(code, text),
    }
}

#[cfg(test)]
mod tests {
    use {super::*, crate::testing::Echo};

    const RESUME: u64 = 7;

    fn every_reason() -> [Reason; 7] {
        [
            Reason::Gap(Cause::PublisherGone),
            Reason::Gap(Cause::Dropped { lane: 1, events: 2 }),
            Reason::Lagged,
            Reason::Overrun,
            Reason::Incomplete,
            Reason::Shutdown,
            Reason::SourceExhausted,
        ]
    }

    fn closing(reason: Reason, resume: Option<u64>) -> Status {
        closed::<Echo>(Close::new(reason, resume), Some(2))
    }

    fn resubscribe() -> String {
        format!("resubscribe with {}", Echo::FROM)
    }

    #[test]
    fn every_non_ok_status_with_a_resume_position_says_so_in_its_message_and_trailer() {
        for reason in every_reason() {
            let status = closing(reason, Some(RESUME));
            if status.code() == Code::Ok {
                assert!(
                    status.metadata().get(Echo::RESUME_HEADER).is_none(),
                    "{reason:?}"
                );
                continue;
            }
            let suffix = format!(", {} {RESUME}", resubscribe());
            assert!(status.message().ends_with(&suffix), "{reason:?}");
            let trailer = status.metadata().get(Echo::RESUME_HEADER).unwrap();
            assert_eq!(trailer, &MetadataValue::from(RESUME), "{reason:?}");
        }
    }

    #[test]
    fn an_unreadable_request_ends_the_stream_quietly_and_an_oversized_one_says_so() {
        let unreadable =
            request_read::<Echo>(Status::internal("failed to decode Protobuf message"));
        let oversized = request_read::<Echo>(Status::out_of_range("message length too large"));

        assert_eq!(unreadable.code(), Code::Ok);
        assert!(unreadable.message().is_empty());
        assert_eq!(oversized.code(), Code::ResourceExhausted);
        let named = format!("{} is too large: ", Echo::REQUEST);
        assert!(oversized.message().starts_with(&named));
    }

    #[test]
    fn a_status_at_a_floor_past_every_position_says_no_replay_is_complete_and_names_no_position() {
        for reason in every_reason() {
            let status = closing(reason, Some(NO_COMPLETE_REPLAY));
            assert!(!status.message().contains(&resubscribe()), "{reason:?}");
            assert!(
                !status.message().contains(&NO_COMPLETE_REPLAY.to_string()),
                "{reason:?}"
            );
            assert!(
                status.metadata().get(Echo::RESUME_HEADER).is_none(),
                "{reason:?}"
            );
            if status.code() != Code::Ok {
                assert!(
                    status.message().ends_with(", no replay is complete"),
                    "{reason:?}"
                );
            }
        }
    }

    #[test]
    fn a_status_without_a_resume_position_carries_neither_text_nor_trailer() {
        for reason in every_reason() {
            let status = closing(reason, None);
            assert!(!status.message().contains(&resubscribe()), "{reason:?}");
            assert!(
                status.metadata().get(Echo::RESUME_HEADER).is_none(),
                "{reason:?}"
            );
        }
    }
}
