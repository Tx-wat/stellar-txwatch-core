#!/bin/bash
cd "c:\Users\USER\Desktop\tx-wat 2\stellar-txwatch-core"
git add -A
git commit -m "fix: resolve issues #655, #713, #714, #715

- #655: Add txwatch cursor subcommand for listing and resetting cursors
  - Implement cursor list and cursor reset with --contract and --to flags
  - Add Healthcheck command for container PID 1 checks
  
- #713: Eliminate duplicate envelope/pagination structs
  - Clean up horizon.rs dead code, keep lib.rs as canonical
  - Mark horizon.rs as DEAD CODE with note about consolidation
  - Remove duplicate HorizonPage and EmbeddedRecords structs
  
- #714: Implement clock injection harness for deterministic testing
  - Add clock.rs module with Clock trait and implementations
  - Create RealClock, FixedClock, IncrementingClock for testing
  - Update evaluate functions to accept optional Clock parameter
  - Thread clock through rule evaluation to remove hard-coded Utc::now()
  - Public APIs remain backward compatible with production clock default
  
- #715: Fix header validation for case-insensitive duplicates
  - Change duplicate detection to track both canonical and original names
  - Report both header name spellings in validation error message
  - Update tests to verify both spellings are reported"

git push -u origin fixes/issues-655-713-714-715
