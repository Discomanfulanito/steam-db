### Why a data lakehouse?

Since everything is stored in the same Object Storage, a lakehouse unifies the storage, guarantee ACID transactions and tracks historical schema changs. Also, it locks us out of one single vendor and we can even run it on our local filesystem and noone will notice.

### Why apache iceberg?

I dont know yet. Honestly, cuz I like Apache, but I'll have to do some serious digging and justification.

### SCD2 Tracking

For now, we track slow changing company attributes (like ticker, sector, ...) with SCD2 date tracking. There is a little thing to take notice though, which is that until there is a change in the SCD, every appended row is set as valid-from 1970 to valid to NULL (present), which MIGHT not be true historically but we have no better info. We are tracking changes, but past data is gathered upfront, thus backdating assumes that the first observed sector/tick was valid up until that moment.

### WAP on the bronze layer

The data on landing is not guaranteed to be consistent or adhere to schemas by any means. Imposing a WAP guarantees we have guardrails so if there is a sudden schema change, or some data is corrupted, the bronze layer is never affected.

Why only bronze layer? Well, bronze is our source of truth. If we mess bronze up, recovering is hard. By contrast, silver is computed deterministically from bronze. So yeah, if it fails, we can just fix the query.
