
package com.orderpulse;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

public class DatabaseConnectionTest {

    public static void main(String[] args) {

        String url = "jdbc:postgresql://localhost:5433/orderpulse";
        String username = "orderpulse";
        String password = "orderpulse_dev";

        String sql = "SELECT current_database(), current_user, now()";

        try (
            Connection connection =
                DriverManager.getConnection(url, username, password);

            PreparedStatement statement =
                connection.prepareStatement(sql);

            ResultSet resultSet = statement.executeQuery()
        ) {

            if (resultSet.next()) {
                System.out.println("Database connected successfully!");

                System.out.println(
                    "Database: " + resultSet.getString(1)
                );

                System.out.println(
                    "User: " + resultSet.getString(2)
                );

                System.out.println(
                    "Server Time: " + resultSet.getString(3)
                );
            }

        } catch (SQLException e) {
            System.err.println("Database connection failed!");
            e.printStackTrace();
        }
    }
}
