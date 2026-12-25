# Suite B: Directory Operations

Prefix: `/dir-ops/`

## Steps

```
1. Create folder at /dir-ops/my-folder
   → assert: exists, type is FOLDER

2. Resolve /dir-ops/my-folder (existing folder)
   → try createFile at same path → assert: throws error

3. Create folder at /dir-ops/folder with space
   → assert: exists

4. Create 5 files inside /dir-ops/my-folder/:
     0.tmp, 1.tmp, 2.tmp, 3.tmp, 4.tmp
   → getChildren of /dir-ops/my-folder/
   → assert: 5 children

5. Create nested structure under /dir-ops/find-tests/:
     child-file.tmp
     child-file2.tmp
     child-dir/
     child-dir/descendant.tmp
     child-dir/descendant2.tmp
     child-dir/descendant-dir/
   → find SELECT_CHILDREN → assert: 3
   → find SELECT_FOLDERS → assert: 3
   → find SELECT_FILES → assert: 4
   → find EXCLUDE_SELF → assert: 6

6. Delete children of /dir-ops/find-tests/ (EXCLUDE_SELF)
   → find SELECT_ALL → assert: 1 (only the folder itself)

7. Create files inside /dir-ops/special-names/ (names are literal S3 key parts):
     100%.txt, a%20b.txt, a b.txt, br[1].txt, h#1.txt, q?x=1.txt
   → getChildren of /dir-ops/special-names/
   → assert: every child exists and the S3 keys match the names exactly
```

## Teardown

Delete `/dir-ops/` recursively.

## Dependencies

Step 2 depends on step 1. Steps 3–5 are independent of each other. Step 6 depends on step 5. Step 7 is
independent.
