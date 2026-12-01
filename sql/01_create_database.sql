/* ============================================================
   Project: Hamman Analytics
/* ============================================================
   Project: Hamman Analytics
   File: 01_create_database.sql
   Description: Creates project database if it does not exist
   Author: Wilmer Lozano
   ============================================================ */

IF DB_ID('HammanDW') IS NULL
BEGIN
    CREATE DATABASE HammanDW;
END
GO