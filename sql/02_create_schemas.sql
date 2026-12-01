/* ============================================================
   Project: Hamman Analytics
   File: 02_create_schemas.sql
   Description: Creates project schemas
   Author: Wilmer Lozano
   ============================================================ */

USE HammanDW;
GO

-- check schema 'raw'
IF NOT EXISTS
(
SELECT 1 FROM sys.schemas 
WHERE name = 'raw'
)
BEGIN
	EXEC('CREATE SCHEMA raw');
END
GO

-- Check schema 'staging'
IF NOT EXISTS
(
SELECT 1 FROM sys.schemas
WHERE name = 'staging'
)
BEGIN
	EXEC('CREATE SCHEMA staging');
END
GO

-- Check schema dw
IF NOT EXISTS
(
SELECT 1 FROM sys.schemas
WHERE name = 'dw'
)
BEGIN
	EXEC('CREATE SCHEMA dw');
END
GO

-- Check schema bi
IF NOT EXISTS
(
SELECT 1 FROM sys.schemas
WHERE name = 'bi'
)
BEGIN
	EXEC('CREATE SCHEMA bi')
END
GO