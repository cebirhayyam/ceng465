package CENG465.experiment_1;

import CENG465.DatabaseUtil.DatabaseManager;

import java.sql.*;
import java.util.UUID;

public class EventualConsistencyExperiment {

    public static void runTest() {
        System.out.println("=====================================================");
        System.out.println("🚀 BAŞLIYOR: Deney 1 - Eventual Consistency (INSERT & DELETE)");
        System.out.println("=====================================================");

        String operationId = UUID.randomUUID().toString();
        int insertedPostId = -1;
        long startTimeMs = 0;
        Timestamp leaderTs = null;

        // ---------------------------------------------------------
        // ADIM 1: LEADER'A VERİ YAZMA (INSERT) [cite: 43]
        // ---------------------------------------------------------
        try (Connection leaderConn = DatabaseManager.getLeaderConnection()) {
            int userId = ensureDummyUser(leaderConn);

            String insertPostSql = "INSERT INTO posts (user_id, title, content, version, operation_id) " +
                    "VALUES (?, ?, ?, ?, ?)";

            try (PreparedStatement pstmt = leaderConn.prepareStatement(insertPostSql, Statement.RETURN_GENERATED_KEYS)) {
                pstmt.setInt(1, userId);
                pstmt.setString(2, "Eventual Consistency Test Title");
                pstmt.setString(3, "Bu post gecikmeli tutarlılık deneyi için oluşturuldu.");
                pstmt.setInt(4, 1);
                pstmt.setObject(5, UUID.fromString(operationId));
                pstmt.executeUpdate();

                ResultSet generatedKeys = pstmt.getGeneratedKeys();
                if (generatedKeys.next()) {
                    insertedPostId = generatedKeys.getInt(1);
                }
            }

            String selectTs = "SELECT last_updated FROM posts WHERE id = ?";
            try (PreparedStatement pstmt = leaderConn.prepareStatement(selectTs)) {
                pstmt.setInt(1, insertedPostId);
                ResultSet rs = pstmt.executeQuery();
                if (rs.next()) {
                    leaderTs = rs.getTimestamp(1);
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
                pstmt.setString(4, "EVENTUAL");
                pstmt.setString(5, "INSERT");
                pstmt.setInt(6, 1);
                pstmt.setTimestamp(7, leaderTs);
                pstmt.executeUpdate();
            }

            System.out.println("📍 LEADER: Veri yazıldı (INSERT). Post ID: " + insertedPostId);

        } catch (SQLException e) {
            System.err.println("Leader'a yazarken hata oluştu: " + e.getMessage());
            return;
        }

        // ---------------------------------------------------------
        // ADIM 2: FOLLOWER'DAN PERİYODİK SORGULAMA (INSERT KONTROLÜ) [cite: 44]
        // ---------------------------------------------------------
        long followerDetectTimeMs = 0;
        Timestamp followerTs = null;
        boolean isReplicated = false;
        int attempt = 1;
        long maxWaitMs = 60_000;
        long elapsed = 0;

        System.out.println("\n🔍 FOLLOWER: Ekleme (INSERT) sonrası veri aranıyor...");

        try (Connection followerConn = DatabaseManager.getFollowerConnection()) {
            String checkFollowerSql = "SELECT id FROM posts WHERE operation_id = ?";

            try (PreparedStatement pstmt = followerConn.prepareStatement(checkFollowerSql)) {
                pstmt.setObject(1, UUID.fromString(operationId));

                while (!isReplicated && elapsed < maxWaitMs) {
                    elapsed = System.currentTimeMillis() - startTimeMs;
                    ResultSet rs = pstmt.executeQuery();

                    if (rs.next()) {
                        isReplicated = true;
                        followerDetectTimeMs = System.currentTimeMillis();
                        followerTs = new Timestamp(followerDetectTimeMs);
                        System.out.println("   ✅ Deneme " + attempt + " [+" + elapsed + "ms]: Başarılı! Veri Follower'a ulaştı.");
                    } else {
                        attempt++;
                        Thread.sleep(50);
                    }
                }
            }
        } catch (SQLException | InterruptedException e) {
            System.err.println("Follower okuma hatası: " + e.getMessage());
        }

        // INSERT Log Güncelleme
        if (isReplicated) {
            long latencyMs = followerDetectTimeMs - startTimeMs;
            try (Connection leaderConn = DatabaseManager.getLeaderConnection()) {
                String updateLogSql = "UPDATE replication_logs SET follower_write_time = ?, latency_ms = ? WHERE operation_id = ? AND operation_type = 'INSERT'";
                try (PreparedStatement pstmt = leaderConn.prepareStatement(updateLogSql)) {
                    pstmt.setTimestamp(1, followerTs);
                    pstmt.setLong(2, latencyMs);
                    pstmt.setObject(3, UUID.fromString(operationId));
                    pstmt.executeUpdate();
                }
            } catch (SQLException e) {
                System.err.println("INSERT Log güncellenirken hata oluştu: " + e.getMessage());
            }
        }

        // ---------------------------------------------------------
        // PROJE GEREKSİNİMİ EKLEME -> ADIM 3: LEADER'DAN VERİYİ SİLME (DELETE)
        // ---------------------------------------------------------
        System.out.println("\n📍 LEADER: Veri siliniyor (DELETE)...");
        long deleteStartTimeMs = System.currentTimeMillis();
        Timestamp deleteLeaderTs = new Timestamp(deleteStartTimeMs);

        try (Connection leaderConn = DatabaseManager.getLeaderConnection()) {
            // Log tablosuna DELETE işlemini kaydet
            String insertDeleteLogSql = "INSERT INTO replication_logs (table_name, operation_id, record_id, " +
                    "experiment_type, operation_type, version, leader_write_time) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?)";
            try (PreparedStatement pstmt = leaderConn.prepareStatement(insertDeleteLogSql)) {
                pstmt.setString(1, "posts");
                pstmt.setObject(2, UUID.fromString(operationId));
                pstmt.setInt(3, insertedPostId);
                pstmt.setString(4, "EVENTUAL");
                pstmt.setString(5, "DELETE");
                pstmt.setInt(6, 1);
                pstmt.setTimestamp(7, deleteLeaderTs);
                pstmt.executeUpdate();
            }

            // Gerçek silme işlemi
            String deletePostSql = "DELETE FROM posts WHERE id = ?";
            try (PreparedStatement pstmt = leaderConn.prepareStatement(deletePostSql)) {
                pstmt.setInt(1, insertedPostId);
                pstmt.executeUpdate();
            }
            System.out.println("📍 LEADER: Post başarıyla silindi. Tabloya DELETE logu düşüldü.");

        } catch (SQLException e) {
            System.err.println("Leader üzerinde silme hatası: " + e.getMessage());
            return;
        }

        // ---------------------------------------------------------
        // PROJE GEREKSİNİMİ EKLEME -> ADIM 4: FOLLOWER'DAN SİLİNMEYİ DOĞRULAMA
        // ---------------------------------------------------------
        boolean isDeletedFromFollower = false;
        long deleteFollowerDetectTimeMs = 0;
        Timestamp deleteFollowerTs = null;
        attempt = 1;
        elapsed = 0;

        System.out.println("\n🔍 FOLLOWER: Silme (DELETE) işlemi sonrası verinin yok olması bekleniyor...");

        try (Connection followerConn = DatabaseManager.getFollowerConnection()) {
            String checkFollowerSql = "SELECT id FROM posts WHERE operation_id = ?";

            try (PreparedStatement pstmt = followerConn.prepareStatement(checkFollowerSql)) {
                pstmt.setObject(1, UUID.fromString(operationId));

                while (!isDeletedFromFollower && elapsed < maxWaitMs) {
                    elapsed = System.currentTimeMillis() - deleteStartTimeMs;
                    ResultSet rs = pstmt.executeQuery();

                    if (!rs.next()) { // Eğer veri ARTIK YOKSA silme işlemi Follower'a ulaşmıştır [cite: 30]
                        isDeletedFromFollower = true;
                        deleteFollowerDetectTimeMs = System.currentTimeMillis();
                        deleteFollowerTs = new Timestamp(deleteFollowerDetectTimeMs);
                        System.out.println("   ✅ Deneme " + attempt + " [+" + elapsed + "ms]: Başarılı! Veri Follower'dan da SİLİNDİ. (Nihai Tutarlılık)");
                    } else {
                        attempt++;
                        Thread.sleep(50);
                    }
                }
            }
        } catch (SQLException | InterruptedException e) {
            System.err.println("Follower okuma hatası (Delete takibi): " + e.getMessage());
        }

        // DELETE Log Güncelleme
        if (isDeletedFromFollower) {
            long deleteLatencyMs = deleteFollowerDetectTimeMs - deleteStartTimeMs;
            try (Connection leaderConn = DatabaseManager.getLeaderConnection()) {
                String updateLogSql = "UPDATE replication_logs SET follower_write_time = ?, latency_ms = ? WHERE operation_id = ? AND operation_type = 'DELETE'";
                try (PreparedStatement pstmt = leaderConn.prepareStatement(updateLogSql)) {
                    pstmt.setTimestamp(1, deleteFollowerTs);
                    pstmt.setLong(2, deleteLatencyMs);
                    pstmt.setObject(3, UUID.fromString(operationId));
                    pstmt.executeUpdate();
                }
                System.out.println("📍 LEADER: replication_logs tablosundaki DELETE kaydı güncellendi.");
            } catch (SQLException e) {
                System.err.println("DELETE Log güncellenirken hata oluştu: " + e.getMessage());
            }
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
        String insertUserSql = "INSERT INTO users (username, email, operation_id) VALUES ('eventual_user', 'eventual@test.com', ?)";
        try (PreparedStatement pstmt = conn.prepareStatement(insertUserSql, Statement.RETURN_GENERATED_KEYS)) {
            pstmt.setObject(1, UUID.randomUUID());
            pstmt.executeUpdate();
            ResultSet rs = pstmt.getGeneratedKeys();
            if (rs.next()) {
                return rs.getInt(1);
            }
        }
        return 1;
    }

    public static void runTestDelete() {
        System.out.println("=====================================================");
        System.out.println("🚀 BAŞLIYOR: Deney 1 - Eventual Consistency (SADECE DELETE)");
        System.out.println("=====================================================");

        int postToDelete = -1;
        String operationId = null;

        // ---------------------------------------------------------
        // ADIM 1: SİLİNECEK SON KAYDI OTOMATİK BULMA
        // ---------------------------------------------------------
        try (Connection leaderConn = DatabaseManager.getLeaderConnection()) {
            String findPostSql = "SELECT id, operation_id FROM posts ORDER BY id DESC LIMIT 1";
            try (PreparedStatement pstmt = leaderConn.prepareStatement(findPostSql)) {
                ResultSet rs = pstmt.executeQuery();
                if (rs.next()) {
                    postToDelete = rs.getInt("id");
                    operationId = rs.getString("operation_id");
                } else {
                    System.out.println("🚨 Silinecek herhangi bir post bulunamadı! Lütfen önce veritabanına kayıt ekleyin.");
                    return;
                }
            }
            System.out.println("📍 LEADER: Silinecek son kayıt bulundu -> Post ID: " + postToDelete);
        } catch (SQLException e) {
            System.err.println("Leader üzerinde kayıt aranırken hata oluştu: " + e.getMessage());
            return;
        }

        long deleteStartTimeMs = System.currentTimeMillis();
        Timestamp deleteLeaderTs = new Timestamp(deleteStartTimeMs);

        // ---------------------------------------------------------
        // ADIM 2: LEADER'DAN VERİYİ SİLME (DELETE) VE LOGLAMA
        // ---------------------------------------------------------
        try (Connection leaderConn = DatabaseManager.getLeaderConnection()) {
            // Log tablosuna DELETE işlemini kaydet
            String insertDeleteLogSql = "INSERT INTO replication_logs (table_name, operation_id, record_id, " +
                    "experiment_type, operation_type, version, leader_write_time) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?)";
            try (PreparedStatement pstmt = leaderConn.prepareStatement(insertDeleteLogSql)) {
                pstmt.setString(1, "posts");
                pstmt.setObject(2, UUID.fromString(operationId));
                pstmt.setInt(3, postToDelete);
                pstmt.setString(4, "EVENTUAL");
                pstmt.setString(5, "DELETE");
                pstmt.setInt(6, 1);
                pstmt.setTimestamp(7, deleteLeaderTs);
                pstmt.executeUpdate();
            }

            // Gerçek silme işlemi
            String deletePostSql = "DELETE FROM posts WHERE id = ?";
            try (PreparedStatement pstmt = leaderConn.prepareStatement(deletePostSql)) {
                pstmt.setInt(1, postToDelete);
                pstmt.executeUpdate();
            }
            System.out.println("📍 LEADER: Post ID " + postToDelete + " başarıyla silindi. Log tablosuna işlendi.");

        } catch (SQLException e) {
            System.err.println("Leader üzerinde silme hatası: " + e.getMessage());
            return;
        }

        // ---------------------------------------------------------
        // ADIM 3: FOLLOWER'DAN SİLİNMEYİ DOĞRULAMA
        // ---------------------------------------------------------
        boolean isDeletedFromFollower = false;
        long deleteFollowerDetectTimeMs = 0;
        Timestamp deleteFollowerTs = null;
        int attempt = 1;
        long elapsed = 0;
        long maxWaitMs = 60_000;

        System.out.println("\n🔍 FOLLOWER: Silme işlemi sonrası verinin yok olması bekleniyor...");

        try (Connection followerConn = DatabaseManager.getFollowerConnection()) {
            String checkFollowerSql = "SELECT id FROM posts WHERE id = ?";

            try (PreparedStatement pstmt = followerConn.prepareStatement(checkFollowerSql)) {
                pstmt.setInt(1, postToDelete);

                while (!isDeletedFromFollower && elapsed < maxWaitMs) {
                    elapsed = System.currentTimeMillis() - deleteStartTimeMs;
                    ResultSet rs = pstmt.executeQuery();

                    if (!rs.next()) { // Kayıt artık yoksa, replikasyon tamamlanmıştır
                        isDeletedFromFollower = true;
                        deleteFollowerDetectTimeMs = System.currentTimeMillis();
                        deleteFollowerTs = new Timestamp(deleteFollowerDetectTimeMs);
                        System.out.println("   ✅ Deneme " + attempt + " [+" + elapsed + "ms]: Başarılı! Veri Follower'dan SİLİNDİ. (Nihai Tutarlılık)");
                    } else {
                        attempt++;
                        Thread.sleep(50);
                    }
                }
            }
        } catch (SQLException | InterruptedException e) {
            System.err.println("Follower okuma hatası (Delete takibi): " + e.getMessage());
        }

        // ---------------------------------------------------------
        // ADIM 4: SİLİNME GECİKMESİNİ (LATENCY) LOGLAMA
        // ---------------------------------------------------------
        if (isDeletedFromFollower) {
            long deleteLatencyMs = deleteFollowerDetectTimeMs - deleteStartTimeMs;
            try (Connection leaderConn = DatabaseManager.getLeaderConnection()) {
                String updateLogSql = "UPDATE replication_logs SET follower_write_time = ?, latency_ms = ? WHERE operation_id = ? AND operation_type = 'DELETE'";
                try (PreparedStatement pstmt = leaderConn.prepareStatement(updateLogSql)) {
                    pstmt.setTimestamp(1, deleteFollowerTs);
                    pstmt.setLong(2, deleteLatencyMs);
                    pstmt.setObject(3, UUID.fromString(operationId));
                    pstmt.executeUpdate();
                }
                System.out.println("📍 LEADER: replication_logs tablosundaki DELETE gecikmesi (" + deleteLatencyMs + " ms) güncellendi.");
            } catch (SQLException e) {
                System.err.println("DELETE Log güncellenirken hata oluştu: " + e.getMessage());
            }
        }
        System.out.println("=====================================================\n");
    }
}