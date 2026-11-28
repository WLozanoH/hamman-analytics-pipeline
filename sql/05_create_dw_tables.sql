/* Gold: star schema aligned with the existing Power BI semantic model. */
IF OBJECT_ID(N'dw.Dim_Client', N'U') IS NULL
BEGIN
    CREATE TABLE dw.Dim_Client
    (
        client_id   INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_dw_Dim_Client PRIMARY KEY,
        nombre      NVARCHAR(500) NOT NULL,
        dni         BIGINT NOT NULL,
        genero      NVARCHAR(20) NOT NULL,
        CONSTRAINT UQ_dw_Dim_Client_dni UNIQUE (dni)
    );
END;
GO

IF OBJECT_ID(N'dw.Dim_Service', N'U') IS NULL
BEGIN
    CREATE TABLE dw.Dim_Service
    (
        service_id  INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_dw_Dim_Service PRIMARY KEY,
        servicios   NVARCHAR(250) NOT NULL,
        descripcion NVARCHAR(500) NOT NULL,
        CONSTRAINT UQ_dw_Dim_Service_business_key UNIQUE (servicios, descripcion)
    );
END;
GO

IF OBJECT_ID(N'dw.Dim_Payment', N'U') IS NULL
BEGIN
    CREATE TABLE dw.Dim_Payment
    (
        payment_id      INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_dw_Dim_Payment PRIMARY KEY,
        metodo_de_pago  NVARCHAR(150) NOT NULL,
        CONSTRAINT UQ_dw_Dim_Payment_method UNIQUE (metodo_de_pago)
    );
END;
GO

IF OBJECT_ID(N'dw.Dim_Date', N'U') IS NULL
BEGIN
    CREATE TABLE dw.Dim_Date
    (
        [Date]                  DATE NOT NULL CONSTRAINT PK_dw_Dim_Date PRIMARY KEY,
        [Year]                  SMALLINT NOT NULL,
        [Month Number]          TINYINT NOT NULL,
        [Month]                 NVARCHAR(20) NOT NULL,
        [Month Short]           NVARCHAR(3) NOT NULL,
        [Year Month]            CHAR(7) NOT NULL,
        [Quarter]               CHAR(2) NOT NULL,
        [Week Number]           TINYINT NOT NULL,
        [Day]                   TINYINT NOT NULL,
        [Day Name]              NVARCHAR(12) NOT NULL,
        [Day Short]             NVARCHAR(3) NOT NULL,
        [Is Weekend]            NVARCHAR(7) NOT NULL,
        [Year Month Sort]       INT NOT NULL,
        [Year Quarter]          CHAR(7) NOT NULL,
        [Day of Week Number]    TINYINT NOT NULL,
        [Start of Week]         DATE NOT NULL,
        [End of Week]           DATE NOT NULL
    );
END;
GO

IF OBJECT_ID(N'dw.Fact_Sales', N'U') IS NULL
BEGIN
    CREATE TABLE dw.Fact_Sales
    (
        sales_id       BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_dw_Fact_Sales PRIMARY KEY,
        source_row_id  BIGINT NOT NULL,
        fecha          DATE NOT NULL,
        dni            BIGINT NOT NULL,
        client_id      INT NOT NULL,
        service_id     INT NOT NULL,
        payment_id     INT NOT NULL,
        total          DECIMAL(18,2) NOT NULL,
        CONSTRAINT UQ_dw_Fact_Sales_source_row UNIQUE (source_row_id),
        CONSTRAINT FK_dw_Fact_Sales_Date FOREIGN KEY (fecha) REFERENCES dw.Dim_Date([Date]),
        CONSTRAINT FK_dw_Fact_Sales_Client FOREIGN KEY (client_id) REFERENCES dw.Dim_Client(client_id),
        CONSTRAINT FK_dw_Fact_Sales_Service FOREIGN KEY (service_id) REFERENCES dw.Dim_Service(service_id),
        CONSTRAINT FK_dw_Fact_Sales_Payment FOREIGN KEY (payment_id) REFERENCES dw.Dim_Payment(payment_id)
    );
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.Fact_Sales') AND name = N'IX_dw_Fact_Sales_fecha')
    CREATE INDEX IX_dw_Fact_Sales_fecha ON dw.Fact_Sales(fecha);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.Fact_Sales') AND name = N'IX_dw_Fact_Sales_client')
    CREATE INDEX IX_dw_Fact_Sales_client ON dw.Fact_Sales(client_id);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.Fact_Sales') AND name = N'IX_dw_Fact_Sales_service')
    CREATE INDEX IX_dw_Fact_Sales_service ON dw.Fact_Sales(service_id);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.Fact_Sales') AND name = N'IX_dw_Fact_Sales_payment')
    CREATE INDEX IX_dw_Fact_Sales_payment ON dw.Fact_Sales(payment_id);
GO
