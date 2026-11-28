/* Silver: typed and standardized sales rows plus a compact reject quarantine. */
IF OBJECT_ID(N'staging.sales_clean', N'U') IS NULL
BEGIN
    CREATE TABLE staging.sales_clean
    (
        source_row_id   BIGINT NOT NULL CONSTRAINT PK_staging_sales_clean PRIMARY KEY,
        fecha           DATE NOT NULL,
        nombre          NVARCHAR(500) NOT NULL,
        dni             BIGINT NOT NULL,
        genero          NVARCHAR(20) NOT NULL,
        servicios       NVARCHAR(250) NOT NULL,
        descripcion     NVARCHAR(1000) NOT NULL,
        metodo_de_pago  NVARCHAR(150) NOT NULL,
        total           DECIMAL(18,2) NOT NULL,
        cleaned_at_utc  DATETIME2(0) NOT NULL CONSTRAINT DF_staging_sales_cleaned DEFAULT SYSUTCDATETIME()
    );
END;
GO

IF OBJECT_ID(N'staging.sales_reject', N'U') IS NULL
BEGIN
    CREATE TABLE staging.sales_reject
    (
        source_row_id    BIGINT NOT NULL CONSTRAINT PK_staging_sales_reject PRIMARY KEY,
        rejection_reason NVARCHAR(300) NOT NULL,
        rejected_at_utc  DATETIME2(0) NOT NULL CONSTRAINT DF_staging_sales_reject_time DEFAULT SYSUTCDATETIME()
    );
END;
GO
