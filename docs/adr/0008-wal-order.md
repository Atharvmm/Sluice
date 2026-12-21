# 0008 • Order by commit LSN and zero-based sequence (SL-F2/F4)

Draft for owner review. Commit timestamps can coincide. In pgoutput protocol v1 the BEGIN frame supplies a committed transaction’s final LSN and timestamp. Assign one sequence per emitted change, including separate positions for the old and new keys of a primary key move. Validate the COMMIT frame before moving feedback to its end LSN. This permits bounded streaming even when one transaction exceeds memory. Ordering is per key, without a cross-table visibility guarantee.
