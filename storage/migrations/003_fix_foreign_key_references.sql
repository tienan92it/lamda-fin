-- Migration: Fix foreign key references from stocks to tickers
-- This migration ensures all foreign key constraints reference tickers table
-- Run this if foreign keys weren't automatically updated during table rename

-- Step 1: Drop existing foreign key constraint if it references stocks
DO $$
DECLARE
    constraint_name TEXT;
BEGIN
    -- Find and drop foreign key constraint on daily_candles if it exists
    SELECT conname INTO constraint_name
    FROM pg_constraint
    WHERE conrelid = 'daily_candles'::regclass
      AND contype = 'f'
      AND confrelid = 'stocks'::regclass;
    
    IF constraint_name IS NOT NULL THEN
        EXECUTE format('ALTER TABLE daily_candles DROP CONSTRAINT IF EXISTS %I', constraint_name);
        RAISE NOTICE 'Dropped foreign key constraint: %', constraint_name;
    END IF;
END$$;

-- Step 2: Add foreign key constraint referencing tickers table
DO $$
BEGIN
    -- Check if foreign key already exists
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'daily_candles'::regclass
          AND contype = 'f'
          AND confrelid = 'tickers'::regclass
    ) THEN
        ALTER TABLE daily_candles
        ADD CONSTRAINT daily_candles_ticker_fkey
        FOREIGN KEY (ticker) REFERENCES tickers(ticker);
        RAISE NOTICE 'Added foreign key constraint: daily_candles_ticker_fkey';
    ELSE
        RAISE NOTICE 'Foreign key constraint already exists';
    END IF;
END$$;

-- Step 3: Verify all foreign keys reference tickers (not stocks)
DO $$
DECLARE
    fk_record RECORD;
BEGIN
    FOR fk_record IN
        SELECT
            tc.table_name,
            kcu.column_name,
            ccu.table_name AS foreign_table_name
        FROM information_schema.table_constraints AS tc
        JOIN information_schema.key_column_usage AS kcu
          ON tc.constraint_name = kcu.constraint_name
        JOIN information_schema.constraint_column_usage AS ccu
          ON ccu.constraint_name = tc.constraint_name
        WHERE tc.constraint_type = 'FOREIGN KEY'
          AND ccu.table_name = 'stocks'
    LOOP
        RAISE WARNING 'Found foreign key referencing stocks table: %.% -> stocks.%',
            fk_record.table_name,
            fk_record.column_name,
            fk_record.column_name;
    END LOOP;
END$$;

SELECT 'Foreign key references fixed successfully!' as status;

