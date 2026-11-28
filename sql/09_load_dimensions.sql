/* Rebuild Gold dimensions as one deterministic full-snapshot operation. */
CREATE OR ALTER PROCEDURE dw.usp_load_dimensions
AS
BEGIN
    SET NOCOUNT ON;

    /* Remove dependent facts first so dimension rebuilds remain FK-safe. */
    DELETE FROM dw.Fact_Sales;
    DELETE FROM dw.Dim_Client;
    DELETE FROM dw.Dim_Service;
    DELETE FROM dw.Dim_Payment;
    DELETE FROM dw.Dim_Date;

    DBCC CHECKIDENT (N'dw.Dim_Client', RESEED, 0) WITH NO_INFOMSGS;
    DBCC CHECKIDENT (N'dw.Dim_Service', RESEED, 0) WITH NO_INFOMSGS;
    DBCC CHECKIDENT (N'dw.Dim_Payment', RESEED, 0) WITH NO_INFOMSGS;
    DBCC CHECKIDENT (N'dw.Fact_Sales', RESEED, 0) WITH NO_INFOMSGS;

    ;WITH RankedClients AS
    (
        SELECT
            nombre, dni, genero,
            ROW_NUMBER() OVER (PARTITION BY dni ORDER BY source_row_id) AS row_num
        FROM staging.sales_clean
    )
    INSERT INTO dw.Dim_Client (nombre, dni, genero)
    SELECT nombre, dni, genero
    FROM RankedClients
    WHERE row_num = 1;

    INSERT INTO dw.Dim_Service (servicios, descripcion)
    SELECT DISTINCT servicios, descripcion
    FROM staging.sales_clean;

    INSERT INTO dw.Dim_Payment (metodo_de_pago)
    SELECT DISTINCT metodo_de_pago
    FROM staging.sales_clean;

    /* A complete calendar range with Monday-based week fields matching the DAX model. */
    ;WITH Bounds AS
    (
        SELECT MIN(fecha) AS first_date, MAX(fecha) AS last_date
        FROM staging.sales_clean
    ),
    Calendar AS
    (
        SELECT first_date AS calendar_date, last_date
        FROM Bounds
        WHERE first_date IS NOT NULL

        UNION ALL

        SELECT DATEADD(DAY, 1, calendar_date), last_date
        FROM Calendar
        WHERE calendar_date < last_date
    ),
    DateParts AS
    (
        SELECT
            calendar_date,
            YEAR(calendar_date) AS year_number,
            MONTH(calendar_date) AS month_number,
            DAY(calendar_date) AS day_number,
            ((DATEDIFF(DAY, CONVERT(DATE, '19000101', 112), calendar_date) % 7 + 7) % 7) + 1 AS weekday_number
        FROM Calendar
    )
    INSERT INTO dw.Dim_Date
    (
        [Date], [Year], [Month Number], [Month], [Month Short], [Year Month],
        [Quarter], [Week Number], [Day], [Day Name], [Day Short], [Is Weekend],
        [Year Month Sort], [Year Quarter], [Day of Week Number],
        [Start of Week], [End of Week]
    )
    SELECT
        calendar_date,
        year_number,
        month_number,
        CASE month_number
            WHEN 1 THEN N'enero' WHEN 2 THEN N'febrero' WHEN 3 THEN N'marzo'
            WHEN 4 THEN N'abril' WHEN 5 THEN N'mayo' WHEN 6 THEN N'junio'
            WHEN 7 THEN N'julio' WHEN 8 THEN N'agosto' WHEN 9 THEN N'septiembre'
            WHEN 10 THEN N'octubre' WHEN 11 THEN N'noviembre' WHEN 12 THEN N'diciembre'
        END,
        CASE month_number
            WHEN 1 THEN N'ene' WHEN 2 THEN N'feb' WHEN 3 THEN N'mar'
            WHEN 4 THEN N'abr' WHEN 5 THEN N'may' WHEN 6 THEN N'jun'
            WHEN 7 THEN N'jul' WHEN 8 THEN N'ago' WHEN 9 THEN N'sep'
            WHEN 10 THEN N'oct' WHEN 11 THEN N'nov' WHEN 12 THEN N'dic'
        END,
        CONVERT(CHAR(7), calendar_date, 126),
        CONCAT(N'Q', DATEPART(QUARTER, calendar_date)),
        CONVERT(TINYINT,
            (DATEDIFF(DAY, DATEFROMPARTS(year_number, 1, 1), calendar_date)
             + ((DATEDIFF(DAY, CONVERT(DATE, '19000101', 112), DATEFROMPARTS(year_number, 1, 1)) % 7 + 7) % 7)) / 7 + 1),
        day_number,
        CASE weekday_number
            WHEN 1 THEN N'lunes' WHEN 2 THEN N'martes' WHEN 3 THEN N'miércoles'
            WHEN 4 THEN N'jueves' WHEN 5 THEN N'viernes' WHEN 6 THEN N'sábado'
            WHEN 7 THEN N'domingo'
        END,
        CASE weekday_number
            WHEN 1 THEN N'lun' WHEN 2 THEN N'mar' WHEN 3 THEN N'mié'
            WHEN 4 THEN N'jue' WHEN 5 THEN N'vie' WHEN 6 THEN N'sáb'
            WHEN 7 THEN N'dom'
        END,
        CASE WHEN weekday_number IN (6, 7) THEN N'Weekend' ELSE N'Weekday' END,
        year_number * 100 + month_number,
        CONCAT(year_number, N'-Q', DATEPART(QUARTER, calendar_date)),
        weekday_number,
        DATEADD(DAY, 1 - weekday_number, calendar_date),
        DATEADD(DAY, 7 - weekday_number, calendar_date)
    FROM DateParts
    OPTION (MAXRECURSION 0);
END;
GO
