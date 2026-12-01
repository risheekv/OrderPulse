
package com.orderpulse;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;

public class OrderRepository {

    private final String url =
        "jdbc:postgresql://localhost:5433/orderpulse";

    private final String username = "orderpulse";
    private final String password = "orderpulse_dev";

    public boolean processEvent(OrderEvent event) throws SQLException {

        try (Connection connection =
                 DriverManager.getConnection(url, username, password)) {

            connection.setAutoCommit(false);

            try {

                String insertEventSql =
                    "INSERT INTO processed_events " +
                    "(event_id, order_id, event_type, event_sequence) " +
                    "VALUES (?, ?, ?, ?) " +
                    "ON CONFLICT (event_id) DO NOTHING";

                int insertedRows;

                try (PreparedStatement statement =
                         connection.prepareStatement(insertEventSql)) {

                    statement.setString(1, event.getEventId());
                    statement.setString(2, event.getOrderId());
                    statement.setString(3, event.getEventType());
                    statement.setLong(4, event.getSequence());

                    insertedRows = statement.executeUpdate();
                }

                // Event already processed.
                if (insertedRows == 0) {
                    connection.commit();
                    return false;
                }

                applyOrderTransition(connection, event);

                // Both database changes commit together.
                connection.commit();

                return true;

            } catch (SQLException e) {

                connection.rollback();
                throw e;
            }
        }
    }

    private void applyOrderTransition(
        Connection connection,
        OrderEvent event
    ) throws SQLException {

        String eventType = event.getEventType();

        if ("ORDER_CREATED".equals(eventType)) {

            if (event.getSequence() != 1) {
                throw new SQLException("Invalid ORDER_CREATED sequence");
            }

            String sql =
                "INSERT INTO orders " +
                "(order_id, current_status, last_sequence) " +
                "VALUES (?, ?, ?)";

            try (PreparedStatement statement =
                     connection.prepareStatement(sql)) {

                statement.setString(1, event.getOrderId());
                statement.setString(2, eventType);
                statement.setLong(3, event.getSequence());

                statement.executeUpdate();
            }

        } else if ("PAYMENT_COMPLETED".equals(eventType)) {

            updateOrder(
                connection,
                event,
                "ORDER_CREATED",
                1
            );

        } else if ("ORDER_SHIPPED".equals(eventType)) {

            updateOrder(
                connection,
                event,
                "PAYMENT_COMPLETED",
                2
            );

        } else {
            throw new SQLException("Unknown event type: " + eventType);
        }
    }

    private void updateOrder(
        Connection connection,
        OrderEvent event,
        String expectedStatus,
        long expectedSequence
    ) throws SQLException {

        if (event.getSequence() != expectedSequence + 1) {
            throw new SQLException("Invalid event sequence");
        }

        String sql =
            "UPDATE orders " +
            "SET current_status = ?, " +
            "last_sequence = ?, " +
            "updated_at = CURRENT_TIMESTAMP " +
            "WHERE order_id = ? " +
            "AND current_status = ? " +
            "AND last_sequence = ?";

        try (PreparedStatement statement =
                 connection.prepareStatement(sql)) {

            statement.setString(1, event.getEventType());
            statement.setLong(2, event.getSequence());
            statement.setString(3, event.getOrderId());
            statement.setString(4, expectedStatus);
            statement.setLong(5, expectedSequence);

            int updatedRows = statement.executeUpdate();

            if (updatedRows != 1) {
                throw new SQLException(
                    "Invalid order state or out-of-order event: "
                    + event.getOrderId()
                );
            }
        }
    }
}
