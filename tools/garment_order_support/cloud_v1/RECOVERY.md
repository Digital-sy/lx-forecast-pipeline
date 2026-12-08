# Bounded source recovery

This release rebinds the confirmed database instance identity after read-only structure and content reconciliation, keeps unknown identities blocked, and fixes deterministic SSH dependency loading.

Complete directory observations are separate from acknowledged source-version cursors. Only successfully published files advance the cursor. Supported files are processed in batches of at most 15. Unsupported native Sheets and deferred files remain explicit pending items. Date conflicts, parser failures, incomplete fetches and ambiguous commits continue to block publication. Manual interpretation tables remain protected.

The existing schedule and parser semantics are unchanged. This source change is not evidence that all pending files have been processed. Private configuration, directory inventories, business snapshots, receipts, manual decisions and credentials must remain outside Git.
