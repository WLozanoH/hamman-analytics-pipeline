/* Set-based Silver transform with typed values, standard codes and quarantine. */
CREATE OR ALTER PROCEDURE staging.usp_load_sales_clean
AS
BEGIN
    SET NOCOUNT ON;

    DELETE FROM staging.sales_clean;
    DELETE FROM staging.sales_reject;

    ;WITH Parsed AS
    (
        SELECT
            source.row_id,
            COALESCE
            (
                TRY_CONVERT(DATE, NULLIF(LTRIM(RTRIM(source.fecha)), N''), 23),
                TRY_CONVERT(DATE, NULLIF(LTRIM(RTRIM(source.fecha)), N''), 103),
                TRY_CONVERT(DATE, NULLIF(LTRIM(RTRIM(source.fecha)), N''), 126)
            ) AS parsed_fecha,
            NULLIF(LTRIM(RTRIM(source.nombre)), N'') AS parsed_nombre,
            NULLIF(LTRIM(RTRIM(source.dni)), N'') AS dni_text,
            TRY_CONVERT(BIGINT, NULLIF(LTRIM(RTRIM(source.dni)), N'')) AS parsed_dni,
            NULLIF(LTRIM(RTRIM(source.genero)), N'') AS parsed_genero,
            NULLIF(LTRIM(RTRIM(source.servicios)), N'') AS parsed_servicios,
            NULLIF(LTRIM(RTRIM(source.descripcion)), N'') AS parsed_descripcion,
            NULLIF(LTRIM(RTRIM(source.metodo_de_pago)), N'') AS parsed_metodo_de_pago,
            TRY_CONVERT
            (
                DECIMAL(18,2),
                REPLACE(NULLIF(LTRIM(RTRIM(source.total)), N''), N',', N'.')
            ) AS parsed_total
        FROM raw.sales_csv AS source
    )
    SELECT
        parsed.*,
        CASE
            WHEN parsed_fecha IS NULL THEN N'FECHA_INVALIDA'
            WHEN dni_text IS NOT NULL AND parsed_dni IS NULL THEN N'DNI_NO_NUMERICO'
            WHEN parsed_total IS NULL THEN N'TOTAL_INVALIDO'
            ELSE NULL
        END AS rejection_reason
    INTO #parsed_sales
    FROM Parsed AS parsed;

    INSERT INTO staging.sales_reject (source_row_id, rejection_reason)
    SELECT row_id, rejection_reason
    FROM #parsed_sales
    WHERE rejection_reason IS NOT NULL;

    INSERT INTO staging.sales_clean
    (
        source_row_id, fecha, nombre, dni, genero, servicios,
        descripcion, metodo_de_pago, total
    )
    SELECT
        row_id,
        parsed_fecha,
        COALESCE(parsed_nombre, N'DESCONOCIDO'),
        COALESCE(parsed_dni, CONVERT(BIGINT, 9999999999)),
        CASE UPPER(COALESCE(parsed_genero, N'DESCONOCIDO'))
            WHEN N'MASCULINO' THEN N'M'
            WHEN N'HOMBRE' THEN N'M'
            WHEN N'M' THEN N'M'
            WHEN N'FEMENINO' THEN N'F'
            WHEN N'MUJER' THEN N'F'
            WHEN N'F' THEN N'F'
            ELSE N'DESCONOCIDO'
        END,
        UPPER(COALESCE(parsed_servicios, N'OTRO')),
        COALESCE(parsed_descripcion, N'SIN DESCRIPCION'),
        UPPER(COALESCE(parsed_metodo_de_pago, N'OTRO')),
        parsed_total
    FROM #parsed_sales
    WHERE rejection_reason IS NULL;
END;
GO
