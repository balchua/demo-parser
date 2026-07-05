package com.payment.infrastructure.persistence.duckdb;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

public class DuckDbFactory {
    public Connection newConnection() throws SQLException {
        return DriverManager.getConnection("jdbc:duckdb:");
    }
    public Connection newConnection(String file) throws SQLException {
        return DriverManager.getConnection("jdbc:duckdb:" + file);
    }
}
