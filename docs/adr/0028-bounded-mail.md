# 28. Bound platform inputs before Pi builds a commit

The [mail boundaries](0003-owner-steer-hints.md) can select many individually valid inputs. A single combined record can then exceed the shared Kafka producer's limit. Taking over the same sending reservations reproduces that failure.

Select an ordered prefix at each boundary. Reserve at most 128 new inputs and stop before adding a second or later input that would take the stored payload above 3 MiB. The Worker checks the encoded drafts including sender headers before admission, including when recovering reservations made by an older Worker. Each input keeps its original identity. Unreserved items stay pending. An already reserved suffix stays in the mailbox until its own receipt or Stop. Only oversized selections need additional boundaries. Never split a native Pi transaction.

Check the final encoded record before sending. An oversized local record is a refused write. It cannot disable the producer for other Sessions. A failure after handing a record to the producer still retires the shared writer because its outcome can be uncertain.

Upgrade the reservation function and Workers together. Rolling back to unbounded selection can strand large batches again. The mailbox, native records and wire formats are unchanged.
