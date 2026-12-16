import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public final class Replay {
    private static Connection connect() throws SQLException {
        return DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + System.getenv("PGPORT")
                + "/postgres?connectTimeout=5&socketTimeout=60", "lab", System.getenv("PGPASSWORD"));
    }

    private static long cursor(Connection connection) throws SQLException {
        try (var query = connection.createStatement();
             var row = query.executeQuery("SELECT cursor_id FROM progress WHERE job='capture' FOR UPDATE")) {
            row.next();
            return row.getLong(1);
        }
    }

    private static int chunk(Connection connection, long start, boolean inject) throws SQLException {
        try (var insert = connection.prepareStatement("""
                WITH slice AS (
                    SELECT * FROM work WHERE pos > ? ORDER BY pos LIMIT 5000
                ), created AS (
                    INSERT INTO wallets(id,captured) SELECT wallet,amount FROM slice RETURNING id,captured
                ), posted AS (
                    INSERT INTO transfers SELECT 'pay:'||id,id,'capture',captured FROM created RETURNING id,amount
                )
                INSERT INTO journal SELECT id,account,sign*amount FROM posted
                    CROSS JOIN (VALUES ('merchant',1),('channel',-1)) AS legs(account,sign)
                """)) {
            insert.setLong(1,start);
            int legs = insert.executeUpdate();
            if (legs % 2 != 0) throw new SQLException("incomplete double entry");
            if (inject && legs > 0) throw new SQLException("injected after entries, before cursor", "P1003");
            try (var update = connection.prepareStatement("UPDATE progress SET cursor_id=? WHERE job='capture'")) {
                update.setLong(1,start + legs / 2);
                if (update.executeUpdate() != 1) throw new SQLException("missing progress");
            }
            return legs / 2;
        }
    }

    private static void replay(String mode) throws SQLException {
        try (var connection = connect()) {
            connection.setAutoCommit(false);
            long initial = cursor(connection);
            int batches = 0;
            while (true) {
                long start = cursor(connection);
                try {
                    int rows = chunk(connection, start, mode.equals("inject") && batches == 1);
                    connection.commit();
                    if (mode.equals("halt-after-commit") && rows > 0) Runtime.getRuntime().halt(73);
                    if (rows == 0) {
                        if (!mode.equals("resume")) throw new IllegalStateException("missing injection target");
                        System.out.printf("start=%d end=%d committed=%d%n",initial,start,batches);
                        return;
                    }
                    batches++;
                } catch (SQLException failure) {
                    connection.rollback();
                    if (!"P1003".equals(failure.getSQLState())) throw failure;
                    System.out.println(failure.getMessage() + "; rolled back to " + cursor(connection));
                    return;
                }
            }
        }
    }

    private static String refund(String key, int cents) throws SQLException {
        try (var connection = connect(); var call = connection.prepareStatement("SELECT post_refund(?,'race',?)")) {
            call.setString(1,key);
            call.setInt(2,cents);
            try (var result = call.executeQuery()) {
                result.next();
                return result.getString(1);
            }
        } catch (SQLException error) {
            return switch (error.getSQLState()) {
                case "P1001" -> "conflict";
                case "P1002" -> "insufficient";
                default -> throw error;
            };
        }
    }

    private static void race() throws Exception {
        try (var connection = connect(); var query = connection.createStatement()) {
            query.execute("INSERT INTO wallets(id,captured) VALUES ('race',10000)");
            query.execute("INSERT INTO transfers VALUES ('test','race','capture',10000)");
            query.execute("INSERT INTO journal VALUES ('test','merchant',10000),('test','channel',-10000)");
        }
        var pool = Executors.newFixedThreadPool(10);
        try {
            for (int phase = 0; phase < 2; phase++) {
                var tasks = new ArrayList<Callable<String>>();
                var barrier = new CountDownLatch(10);
                for (int index = 0; index < (phase == 0 ? 100 : 10); index++) {
                    String id = phase == 0 ? "same" : "other-" + index;
                    tasks.add(() -> {
                        barrier.countDown();
                        if (!barrier.await(10,TimeUnit.SECONDS)) throw new IllegalStateException("worker timeout");
                        return refund(id,id.equals("same") ? 3000 : 6000);
                    });
                }
                int posted = 0;
                String expected = phase == 0 ? "replay" : "insufficient";
                for (var future : pool.invokeAll(tasks)) {
                    String result = future.get();
                    if (result.equals("posted")) posted++;
                    else if (!result.equals(expected)) throw new IllegalStateException(result);
                }
                if (posted != 1) throw new IllegalStateException("posted: " + posted);
                System.out.printf("posted=1 %s=%d%n",expected,tasks.size()-1);
            }
            if (!refund("same",3001).equals("conflict")) throw new IllegalStateException("key reuse");
        } finally {
            pool.shutdownNow();
        }
    }

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "race" -> race();
            case "inject", "halt-after-commit", "resume" -> replay(args[0]);
            default -> throw new IllegalArgumentException(args[0]);
        }
    }
}
