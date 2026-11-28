/* Bootstrap for a clean local install. Safe to re-run: it only creates missing objects. */
USE master;
GO

IF DB_ID(N'HammanDW') IS NULL
BEGIN
    CREATE DATABASE [HammanDW];
END;
GO

USE [HammanDW];
GO

IF SCHEMA_ID(N'raw') IS NULL EXEC(N'CREATE SCHEMA [raw]');
GO
IF SCHEMA_ID(N'staging') IS NULL EXEC(N'CREATE SCHEMA [staging]');
GO
IF SCHEMA_ID(N'dw') IS NULL EXEC(N'CREATE SCHEMA [dw]');
GO
IF SCHEMA_ID(N'bi') IS NULL EXEC(N'CREATE SCHEMA [bi]');
GO
