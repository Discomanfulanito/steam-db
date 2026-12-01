### Implementing the WAP on apache iceberg

This is notes for self.

We create an iceberg branch and write the data there. Then we audit it, and if pass, we fastforward branch.

This new branch is light. Just like git, it uses snapshots with pointers to avoid unnecessarily duplicating data, which makes it lightweight. Then, when we fastforward, we just switch main to this snapshot and done. :D Deletes just append little messages, and compaction takes care of that later.

