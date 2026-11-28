/* Stable BI contract: connect Power BI to these views, not staging tables. */
CREATE OR ALTER VIEW bi.Dim_Client
AS
    SELECT client_id, nombre, dni, genero
    FROM dw.Dim_Client;
GO

CREATE OR ALTER VIEW bi.Dim_Service
AS
    SELECT service_id, servicios, descripcion
    FROM dw.Dim_Service;
GO

CREATE OR ALTER VIEW bi.Dim_Payment
AS
    SELECT payment_id, metodo_de_pago AS [metodo de pago]
    FROM dw.Dim_Payment;
GO

CREATE OR ALTER VIEW bi.Dim_Date
AS
    SELECT
        [Date], [Year], [Month Number], [Month], [Month Short], [Year Month],
        [Quarter], [Week Number], [Day], [Day Name], [Day Short], [Is Weekend],
        [Year Month Sort], [Year Quarter], [Day of Week Number],
        [Start of Week], [End of Week]
    FROM dw.Dim_Date;
GO

CREATE OR ALTER VIEW bi.Fact_Sales
AS
    SELECT sales_id, fecha, dni, client_id, service_id, payment_id, total
    FROM dw.Fact_Sales;
GO

/* Compatibility landing view for the hidden sgt_sales Power BI table. */
CREATE OR ALTER VIEW bi.sgt_sales
AS
    SELECT
        fecha, nombre, dni, genero, servicios, descripcion,
        metodo_de_pago AS [metodo de pago], total
    FROM staging.sales_clean;
GO

CREATE OR ALTER VIEW bi.vw_pipeline_status
AS
    SELECT
        pipeline_name, pipeline_version, source_name, source_row_count,
        valid_row_count, rejected_row_count, last_loaded_utc
    FROM raw.pipeline_control;
GO
