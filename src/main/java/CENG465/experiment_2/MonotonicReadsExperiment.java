package CENG465.experiment_2;

import CENG465.DatabaseUtil.DatabaseManager;

import java.sql.*;
import java.util.UUID;

public class MonotonicReadsExperiment {

    public static void runTest() {
        System.out.println("=====================================================");
        System.out.println("🚀 BAŞLIYOR: Deney 2 - Monotonic Reads");
        System.out.println("=====================================================");

        String operationId = UUID.randomUUID().toString();
        int insertedPostId = -1;
        long startTimeMs = 0;
        Timestamp leaderTs = null;

        // ---------------------------------------------------------
        // ADIM 1: LEADER'A POST EKLE (VERSION=1) VE LOGLA
        // ---------------------------------------------------------
        try (Connection leaderConn = DatabaseManager.getLeaderConnection()) {
            int userId = ensureDummyUser(leaderConn);

            String insertPostSql = "INSERT INTO posts (user_id, title, content, version, operation_id) " +
                    "VALUES (?, ?, ?, ?, ?)";
            try (PreparedStatement pstmt = leaderConn.prepareStatement(insertPostSql)) {
                pstmt.setInt(1, userId);
                pstmt.setString(2, "Monotonic Reads Test Title");
                pstmt.setString(3, "Başlangıç durumu (Version 1).");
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
                pstmt.setString(4, "MONOTONIC");
                pstmt.setString(5, "INSERT");
                pstmt.setInt(6, 1);
                pstmt.setTimestamp(7, leaderTs);
                pstmt.executeUpdate();
            }

            System.out.println("📍 LEADER: Başlangıç verisi yazıldı. Post ID: " + insertedPostId + " | Version: 1");

        } catch (SQLException e) {
            System.err.println("Leader'a yazarken hata oluştu: " + e.getMessage());
            return;
        }

        // ---------------------------------------------------------
        // ADIM 2: VERSION'I 1'DEN 5'E KADAR SIRAYLA GÜNCELLE VE LOGLA
        // ---------------------------------------------------------
        final int finalInsertedPostId = insertedPostId;
        final Timestamp finalLeaderTs = leaderTs;

        Thread updateThread = new Thread(() -> {
            try (Connection leaderConn = DatabaseManager.getLeaderConnection()) {
                String updatePostSql = "UPDATE posts SET version = ?, last_updated = CURRENT_TIMESTAMP WHERE operation_id = ?";
                String insertLogSql = "INSERT INTO replication_logs (table_name, operation_id, record_id, " +
                        "experiment_type, operation_type, version, leader_write_time) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?)";

                try (PreparedStatement postStmt = leaderConn.prepareStatement(updatePostSql);
                     PreparedStatement logStmt = leaderConn.prepareStatement(insertLogSql)) {

                    for (int v = 2; v <= 5; v++) {
                        postStmt.setInt(1, v);
                        postStmt.setObject(2, UUID.fromString(operationId));
                        postStmt.executeUpdate();

                        String selectTs = "SELECT last_updated FROM posts WHERE id = ?";
                        Timestamp updateTs;
                        try (PreparedStatement selStmt = leaderConn.prepareStatement(selectTs)) {
                            selStmt.setInt(1, finalInsertedPostId);
                            ResultSet rs = selStmt.executeQuery();
                            updateTs = rs.next() ? rs.getTimestamp(1) : new Timestamp(System.currentTimeMillis());
                        }

                        logStmt.setString(1, "posts");
                        logStmt.setObject(2, UUID.fromString(operationId));
                        logStmt.setInt(3, finalInsertedPostId);
                        logStmt.setString(4, "MONOTONIC");
                        logStmt.setString(5, "UPDATE");
                        logStmt.setInt(6, v);
                        logStmt.setTimestamp(7, updateTs);
                        logStmt.executeUpdate();

                        Thread.sleep(100);
                    }
                }
                System.out.println("📍 LEADER: Versiyon güncellemeleri (2 -> 5) tamamlandı ve her biri loglandı.");
            } catch (SQLException | InterruptedException e) {
                System.err.println("Leader güncelleme hatası: " + e.getMessage());
            }
        });
        updateThread.start();

        // ---------------------------------------------------------
        // ADIM 3: FOLLOWER'DAN PERİYODİK OKU VE ANLIK LOG GÜNCELLEMESİ YAP
        // ---------------------------------------------------------
        int highestVersionSeen = 0;
        boolean backwardReadDetected = false;
        long maxWaitMs = 60_000;
        long elapsed = 0;

        System.out.println("\n🔍 FOLLOWER: Periyodik okumalar başlatılıyor... (Anomali aranıyor)");

        try (Connection followerConn = DatabaseManager.getFollowerConnection()) {
            String checkFollowerSql = "SELECT version FROM posts WHERE operation_id = ?";

            try (PreparedStatement pstmt = followerConn.prepareStatement(checkFollowerSql)) {
                pstmt.setObject(1, UUID.fromString(operationId));

                while (highestVersionSeen < 5 && elapsed < maxWaitMs) {
                    ResultSet rs = pstmt.executeQuery();
                    elapsed = System.currentTimeMillis() - startTimeMs;

                    if (rs.next()) {
                        int currentVersion = rs.getInt("version");

                        if (currentVersion > highestVersionSeen) {
                            highestVersionSeen = currentVersion;
                            Timestamp versionFollowerTs = new Timestamp(System.currentTimeMillis());

                            System.out.println("   ✅ Yeni Versiyon Görüldü: Version " + currentVersion + " [+" + elapsed + "ms]");

                            try (Connection logConn = DatabaseManager.getLeaderConnection()) {
                                String updateLogSql = "UPDATE replication_logs SET follower_write_time = ?, latency_ms = ? " +
                                        "WHERE operation_id = ? AND version = ? AND operation_type = 'UPDATE'";
                                try (PreparedStatement logStmt = logConn.prepareStatement(updateLogSql)) {
                                    logStmt.setTimestamp(1, versionFollowerTs);
                                    logStmt.setLong(2, elapsed);
                                    logStmt.setObject(3, UUID.fromString(operationId));
                                    logStmt.setInt(4, currentVersion);
                                    logStmt.executeUpdate();
                                }
                            } catch (SQLException e) {
                                System.err.println("Versiyon log güncelleme hatası: " + e.getMessage());
                            }

                        } else if (currentVersion < highestVersionSeen) {
                            System.out.println("   ⚠️ ANOMALİ (BACKWARD READ): En yüksek Version " + highestVersionSeen +
                                    " görülmüştü ama şimdi Version " + currentVersion + " okundu! [+" + elapsed + "ms]");
                            backwardReadDetected = true;

                            // ---------------------------------------------------------
                            // YENİ EKLEMEYE DAİR DÜZENLEME: ANOMALİYİ VERİ TABANINA KAYDET
                            // ---------------------------------------------------------
                            try (Connection logConn = DatabaseManager.getLeaderConnection()) {
                                String insertAnomalySql = "INSERT INTO replication_logs (table_name, operation_id, record_id, " +
                                        "experiment_type, operation_type, version, leader_write_time, follower_write_time, latency_ms) " +
                                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)";
                                try (PreparedStatement logStmt = logConn.prepareStatement(insertAnomalySql)) {
                                    logStmt.setString(1, "posts");
                                    logStmt.setObject(2, UUID.fromString(operationId));
                                    logStmt.setInt(3, finalInsertedPostId);
                                    logStmt.setString(4, "MONOTONIC");
                                    logStmt.setString(5, "MONOTONIC_ANOMALY");
                                    logStmt.setInt(6, currentVersion); // Hatalı (eski) okunan versiyon numarası
                                    logStmt.setTimestamp(7, finalLeaderTs); // İlk kayıt referans zamanı
                                    logStmt.setTimestamp(8, new Timestamp(System.currentTimeMillis())); // Tespit anı
                                    logStmt.setLong(9, elapsed); // Ne kadar süre sonra tespit edildiği (ms)
                                    logStmt.executeUpdate();
                                }
                            } catch (SQLException e) {
                                System.err.println("Anomali log tablosuna yazılırken hata oluştu: " + e.getMessage());
                            }
                        }
                    }

                    Thread.sleep(20);
                }
            }
        } catch (SQLException | InterruptedException e) {
            System.err.println("Follower okuma hatası: " + e.getMessage());
        }

        try {
            updateThread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        if (highestVersionSeen < 5) {
            System.out.println("🚨 HATA: 60 saniye boyunca Version 5 Follower'a gelmedi! Replikasyon bağlantısını kontrol edin.");
            return;
        }

        // ---------------------------------------------------------
        // ADIM 4: SONUÇLARI DEĞERLENDİRME
        // ---------------------------------------------------------
        System.out.println("\n📊 SONUÇ: Monotonic Reads Deneyi Tamamlandı.");

        if (backwardReadDetected) {
            System.out.println("❌ Başarısız: Geriye dönük okuma (Backward Read) tespit edildi. Monotonicity ihlali var!");
            System.out.println("📍 LEADER: İhlal detayları 'MONOTONIC_ANOMALY' tipiyle replication_logs tablosuna işlendi.");
        } else {
            System.out.println("✅ Başarılı: Tüm okumalar monotonik olarak ilerledi. İhlal yok.");
            System.out.println("📍 LEADER: Tüm versiyon gecikmeleri replication_logs tablosuna başarıyla işlendi.");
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
        String insertUserSql = "INSERT INTO users (username, email, operation_id) VALUES ('monotonic_user', 'monotonic@test.com', ?)";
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