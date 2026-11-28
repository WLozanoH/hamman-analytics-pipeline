/* Bronze: the row-level text values exported by the existing Python ETL. */
IF OBJECT_ID(N'raw.sales_csv', N'U') IS NULL
BEGIN
    CREATE TABLE raw.sales_csv
    (
        row_id              BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_raw_sales_csv PRIMARY KEY,
        fecha               NVARCHAR(64)  NULL,
        nombre              NVARCHAR(500) NULL,
        dni                 NVARCHAR(50)  NULL,
        genero              NVARCHAR(50)  NULL,
        servicios           NVARCHAR(250) NULL,
        descripcion         NVARCHAR(1000) NULL,
        metodo_de_pago      NVARCHAR(150) NULL,
        total               NVARCHAR(50)  NULL,
        loaded_at_utc       DATETIME2(0) NOT NULL CONSTRAINT DF_raw_sales_csv_loaded DEFAULT SYSUTCDATETIME()
    );
END;
GO

/* One current snapshot per pipeline; the hash and version prevent repeat loads. */
IF OBJECT_ID(N'raw.pipeline_control', N'U') IS NULL
BEGIN
    CREATE TABLE raw.pipeline_control
    (
        pipeline_name       SYSNAME NOT NULL CONSTRAINT PK_raw_pipeline_control PRIMARY KEY,
        source_hash         CHAR(64) NOT NULL,
        pipeline_version    VARCHAR(32) NOT NULL,
        source_name         NVARCHAR(260) NOT NULL,
        source_row_count    BIGINT NOT NULL,
        valid_row_count     BIGINT NOT NULL,
        rejected_row_count  BIGINT NOT NULL,
        last_loaded_utc     DATETIME2(0) NOT NULL
    );
END;
GO
