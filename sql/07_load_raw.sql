/* Idempotency gate and committed-load watermark for one current CSV snapshot. */
CREATE OR ALTER PROCEDURE raw.usp_begin_sales_load
    @SourceHash CHAR(64),
    @PipelineVersion VARCHAR(32),
    @ExpectedRows BIGINT,
    @Force BIT = 0
AS
BEGIN
    SET NOCOUNT ON;

    IF @ExpectedRows <= 0
    BEGIN
        ;THROW 51000, 'The clean sales CSV must contain at least one data row.', 1;
    END;

    DECLARE @LockResult INT;
    EXEC @LockResult = sys.sp_getapplock
        @Resource = N'HammanDW.SalesCsvLoad',
        @LockMode = N'Exclusive',
        @LockOwner = N'Session',
        @LockTimeout = 0;

    IF @LockResult < 0
    BEGIN
        ;THROW 51001, 'Another Hamman CSV load is already running.', 1;
    END;

    DECLARE @ShouldLoad BIT = 1;

    IF @Force = 0 AND EXISTS
    (
        SELECT 1
        FROM raw.pipeline_control AS control
        WHERE control.pipeline_name = N'sales_csv'
          AND control.source_hash = @SourceHash
          AND control.pipeline_version = @PipelineVersion
          AND control.source_row_count = @ExpectedRows
          AND @ExpectedRows = (SELECT COUNT_BIG(*) FROM raw.sales_csv)
          AND @ExpectedRows =
              (SELECT COUNT_BIG(*) FROM staging.sales_clean)
              + (SELECT COUNT_BIG(*) FROM staging.sales_reject)
          AND (SELECT COUNT_BIG(*) FROM dw.Fact_Sales)
              = (SELECT COUNT_BIG(*) FROM staging.sales_clean)
    )
        SET @ShouldLoad = 0;

    IF @ShouldLoad = 1
        TRUNCATE TABLE raw.sales_csv;

    SELECT @ShouldLoad AS should_load;
END;
GO

CREATE OR ALTER PROCEDURE raw.usp_complete_sales_load
    @SourceHash CHAR(64),
    @PipelineVersion VARCHAR(32),
    @SourceName NVARCHAR(260)
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @SourceRows BIGINT = (SELECT COUNT_BIG(*) FROM raw.sales_csv);
    DECLARE @ValidRows BIGINT = (SELECT COUNT_BIG(*) FROM staging.sales_clean);
    DECLARE @RejectedRows BIGINT = (SELECT COUNT_BIG(*) FROM staging.sales_reject);

    UPDATE raw.pipeline_control
    SET source_hash = @SourceHash,
        pipeline_version = @PipelineVersion,
        source_name = @SourceName,
        source_row_count = @SourceRows,
        valid_row_count = @ValidRows,
        rejected_row_count = @RejectedRows,
        last_loaded_utc = SYSUTCDATETIME()
    WHERE pipeline_name = N'sales_csv';

    IF @@ROWCOUNT = 0
    BEGIN
        INSERT INTO raw.pipeline_control
        (
            pipeline_name, source_hash, pipeline_version, source_name,
            source_row_count, valid_row_count, rejected_row_count, last_loaded_utc
        )
        VALUES
        (
            N'sales_csv', @SourceHash, @PipelineVersion, @SourceName,
            @SourceRows, @ValidRows, @RejectedRows, SYSUTCDATETIME()
        );
    END;
END;
GO
