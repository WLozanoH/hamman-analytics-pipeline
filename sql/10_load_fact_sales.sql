/* One fact row per cleaned CSV record, matching the existing Power BI grain. */
CREATE OR ALTER PROCEDURE dw.usp_load_fact_sales
AS
BEGIN
    SET NOCOUNT ON;

    /* Makes this procedure safe to retry independently. */
    DELETE FROM dw.Fact_Sales;
    DBCC CHECKIDENT (N'dw.Fact_Sales', RESEED, 0) WITH NO_INFOMSGS;

    INSERT INTO dw.Fact_Sales
    (
        source_row_id, fecha, dni, client_id, service_id, payment_id, total
    )
    SELECT
        sales.source_row_id,
        sales.fecha,
        sales.dni,
        client.client_id,
        service.service_id,
        payment.payment_id,
        sales.total
    FROM staging.sales_clean AS sales
    INNER JOIN dw.Dim_Client AS client
        ON client.dni = sales.dni
    INNER JOIN dw.Dim_Service AS service
        ON service.servicios = sales.servicios
       AND service.descripcion = sales.descripcion
    INNER JOIN dw.Dim_Payment AS payment
        ON payment.metodo_de_pago = sales.metodo_de_pago
    INNER JOIN dw.Dim_Date AS date_dim
        ON date_dim.[Date] = sales.fecha;

    DECLARE @SilverRows BIGINT = (SELECT COUNT_BIG(*) FROM staging.sales_clean);
    DECLARE @FactRows BIGINT = (SELECT COUNT_BIG(*) FROM dw.Fact_Sales);

    IF @SilverRows <> @FactRows
        THROW 51010, 'Fact_Sales row count does not match the Silver clean row count.', 1;
END;
GO
