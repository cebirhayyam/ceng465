package CENG465.DatabaseUtil;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

public class DatabaseManager {

    // URL sonlarındaki timezone parametresi (opsiyonel olarak kalabilir, zararı yoktur,
    // ancak Timestamp nesnesi kullandığımız için artık zorunlu değil)
    private static final String LEADER_URL = "jdbc:postgresql://56.228.22.208:5432/postgres";
    private static final String FOLLOWER_URL = "jdbc:postgresql://3.67.94.165:5432/postgres";

    private static final String USER = "postgres";
    private static final String PASSWORD = "AaBbcC?_1526_*-/852";

    /**
     * Leader (Primary) veri tabanına yazma ve okuma işlemleri için bağlantı sağlar.
     */
    public static Connection getLeaderConnection() throws SQLException {
        return DriverManager.getConnection(LEADER_URL, USER, PASSWORD);
    }

    /**
     * Follower (Secondary) veri tabanına SADECE OKUMA işlemleri için bağlantı sağlar.
     */
    public static Connection getFollowerConnection() throws SQLException {
        return DriverManager.getConnection(FOLLOWER_URL, USER, PASSWORD);
    }

    // NOT: getCurrentTimestampString() ve ISO_FORMATTER tamamen kaldırıldı.
    // Zaman yönetimi doğrudan java.sql.Timestamp ile yapılacak.
}