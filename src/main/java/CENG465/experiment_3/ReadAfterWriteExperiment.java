package CENG465.experiment_3;

import CENG465.DatabaseUtil.DatabaseManager;

import java.sql.*;
import java.util.UUID;

public class ReadAfterWriteExperiment {

    public static void runTest() {
        System.out.println("=====================================================");
        System.out.println("🚀 BAŞLIYOR: Deney 3 - Read-After-Write Consistency");
        System.out.println("=====================================================");

        String operationId = UUID.randomUUID().toString();
        int insertedPostId = -1;
        long startTimeMs = 0;
        Timestamp leaderTs = null;

        // ---------------------------------------------------------
        // ADIM 1: LEADER'A VERİ YAZMA VE LOGLAMA
        // ---------------------------------------------------------
        try (Connection leaderConn = DatabaseManager.getLeaderConnection()) {
            int userId = ensureDummyUser(leaderConn);

            String insertPostSql = "INSERT INTO posts (user_id, title, content, version, operation_id) " +
                    "VALUES (?, ?, ?, ?, ?)";
            try (PreparedStatement pstmt = leaderConn.prepareStatement(insertPostSql)) {
                pstmt.setInt(1, userId);
                pstmt.setString(2, "Read-After-Write Test Title");
                pstmt.setString(3, "Bu post yazdıktan hemen sonra okuma deneyi içindir.");
                pstmt.setInt(4, 1);
                pstmt.setObject(5, UUID.fromString(operationId));
                pstmt.executeUpdate();
            }

            String selectIdTs = "SELECT id, last_updated FROM posts WHERE operation_id = ?";
            try (PreparedStatement pstmt = leaderConn.prepareStatement(selectIdTs)) {
                pstmt.setObject(1, UUID.fromString(operationId));
                ResultSet rs = pstmt.executeQuery();
                if (rs.next()) {
                    insertedPostId = rs.getInt(1);
                    leaderTs = rs.getTimestamp(2);
                    startTimeMs = leaderTs.getTime();
                }
            }

            String insertLogSql = "INSERT INTO replication_logs (table_name, operation_id, record_id, " +
                    "experiment_type, operation_type, version, leader_write_time) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?)";
            try (PreparedStatement pstmt = leaderConn.prepareStatement(insertLogSql)) {
                pstmt.setString(1, "posts");
                pstmt.setObject(2, UUID.fromString(operationId));
                pstmt.setInt(3, insertedPostId);
                pstmt.setString(4, "RAW");
                pstmt.setString(5, "INSERT");
                pstmt.setInt(6, 1);
                pstmt.setTimestamp(7, leaderTs);
                pstmt.executeUpdate();
            }

            System.out.println("📍 LEADER: Veri yazıldı. Post ID: " + insertedPostId);

            // ---------------------------------------------------------
            // ADIM 2: LEADER'DAN HEMEN OKUMA (READ-YOUR-WRITES DOĞRULAMASI)
            // ---------------------------------------------------------
            System.out.println("\n🔍 LEADER: Yazılan veri Leader üzerinden anında okunmaya çalışılıyor...");
            String readLeaderSql = "SELECT id FROM posts WHERE operation_id = ?";
            try (PreparedStatement pstmt = leaderConn.prepareStatement(readLeaderSql)) {
                pstmt.setObject(1, UUID.fromString(operationId));
                ResultSet rs = pstmt.executeQuery();
                if (rs.next()) {
                    System.out.println("   ✅ BAŞARILI! Veri Leader'da anında görüldü. (Read-After-Write sağlandı)");
                } else {
                    System.out.println("   🚨 KRİTİK HATA! Leader'a yazılan veri Leader'dan okunamadı!");
                    return;
                }
            }

        } catch (SQLException e) {
            System.err.println("Leader'a yazarken/okurken hata oluştu: " + e.getMessage());
            return;
        }

        // ---------------------------------------------------------
        // ADIM 3: FOLLOWER'DAN PERİYODİK SORGULAMA
        // ---------------------------------------------------------
        long followerDetectTimeMs = 0;
        Timestamp followerTs = null;
        boolean isReplicated = false;
        int attempt = 1;

        long maxWaitMs = 60_000;
        long elapsed = 0;

        System.out.println("\n🔍 FOLLOWER: Diğer istemciler (Follower) için gecikme ölçülüyor...");

        try (Connection followerConn = DatabaseManager.getFollowerConnection()) {
            String checkFollowerSql = "SELECT id FROM posts WHERE operation_id = ?";

            try (PreparedStatement pstmt = followerConn.prepareStatement(checkFollowerSql)) {
                pstmt.setObject(1, UUID.fromString(operationId));

                while (!isReplicated && elapsed < maxWaitMs) {
                    ResultSet rs = pstmt.executeQuery();
                    elapsed = System.currentTimeMillis() - startTimeMs;

                    if (rs.next()) {
                        isReplicated = true;
                        followerDetectTimeMs = System.currentTimeMillis();
                        followerTs = new Timestamp(followerDetectTimeMs);
                        System.out.println("   ✅ Deneme " + attempt + " [+" + elapsed + "ms]: Veri Follower'da görüldü.");
                    } else {
                        System.out.println("   ❌ Deneme " + attempt + " [+" + elapsed + "ms]: BAŞARISIZ! Veri henüz Follower'da YOK.");
                        attempt++;
                        Thread.sleep(10);
                    }
                }
            }
        } catch (SQLException | InterruptedException e) {
            System.err.println("Follower okuma hatası: " + e.getMessage());
        }

        if (!isReplicated) {
            System.out.println("🚨 HATA: 60 saniye boyunca veri Follower'a gelmedi! Replikasyon bağlantısını kontrol edin.");
            return;
        }

        // ---------------------------------------------------------
        // ADIM 4: GECİKMEYİ HESAPLAMA VE LOG GÜNCELLEME
        // ---------------------------------------------------------
        long latencyMs = followerDetectTimeMs - startTimeMs;
        System.out.println("\n📊 SONUÇ: Read-After-Write Deneyi Tamamlandı.");
        System.out.println("⏳ Follower'a Yansıma Gecikmesi: " + latencyMs + " ms");

        try (Connection leaderConn = DatabaseManager.getLeaderConnection()) {
            String updateLogSql = "UPDATE replication_logs SET follower_write_time = ?, latency_ms = ? WHERE operation_id = ?";
            try (PreparedStatement pstmt = leaderConn.prepareStatement(updateLogSql)) {
                pstmt.setTimestamp(1, followerTs);
                pstmt.setLong(2, latencyMs);
                pstmt.setObject(3, UUID.fromString(operationId));
                pstmt.executeUpdate();
            }
            System.out.println("📍 LEADER: replication_logs tablosu güncellendi.");
        } catch (SQLException e) {
            System.err.println("Log güncellenirken hata oluştu: " + e.getMessage());
        }
        System.out.println("=====================================================\n");
    }

    private static int ensureDummyUser(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            ResultSet rs = stmt.executeQuery("SELECT id FROM users LIMIT 1");
            if (rs.next()) {
                return rs.getInt(1);
            }
        }
        String insertUserSql = "INSERT INTO users (username, email, operation_id) VALUES ('raw_user', 'raw@test.com', ?)";
        try (PreparedStatement pstmt = conn.prepareStatement(insertUserSql)) {
            pstmt.setObject(1, UUID.randomUUID());
            pstmt.executeUpdate();
        }
        String selectIdSql = "SELECT id FROM users ORDER BY id DESC LIMIT 1";
        try (PreparedStatement pstmt = conn.prepareStatement(selectIdSql)) {
            ResultSet rs = pstmt.executeQuery();
            if (rs.next()) {
                return rs.getInt(1);
            }
        }
        return 1;
    }
}