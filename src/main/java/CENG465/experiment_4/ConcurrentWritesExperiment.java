package CENG465.experiment_4;

import CENG465.DatabaseUtil.DatabaseManager;

import java.sql.*;
import java.util.*;

public class ConcurrentWritesExperiment {

    public static void runTest() {
        System.out.println("=====================================================");
        System.out.println("🚀 BAŞLIYOR: Deney 4 - Concurrent Writes (Eşzamanlı Yazma)");
        System.out.println("=====================================================");

        int totalPosts = 5;
        String[] operationIds = new String[totalPosts];
        int[] insertedPostIds = new int[totalPosts];
        long[] startTimesMs = new long[totalPosts];
        Timestamp[] leaderWriteTimes = new Timestamp[totalPosts];

        // ---------------------------------------------------------
        // ADIM 1: LEADER'A ART ARDA HIZLICA 5 ADET POST YAZMA VE LOGLAMA
        // ---------------------------------------------------------
        try (Connection leaderConn = DatabaseManager.getLeaderConnection()) {
            int userId = ensureDummyUser(leaderConn);

            String insertPostSql = "INSERT INTO posts (user_id, title, content, version, operation_id) " +
                    "VALUES (?, ?, ?, ?, ?)";
            String insertLogSql = "INSERT INTO replication_logs (table_name, operation_id, record_id, " +
                    "experiment_type, operation_type, version, leader_write_time) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?)";

            try (PreparedStatement postStmt = leaderConn.prepareStatement(insertPostSql);
                 PreparedStatement logStmt = leaderConn.prepareStatement(insertLogSql)) {

                System.out.println("📍 LEADER: " + totalPosts + " adet veri art arda hızla yazılıyor...");

                for (int i = 0; i < totalPosts; i++) {
                    int seqNumber = i + 1;
                    operationIds[i] = UUID.randomUUID().toString();

                    postStmt.setInt(1, userId);
                    postStmt.setString(2, "Concurrent Write Test - Seq " + seqNumber);
                    postStmt.setString(3, "Eşzamanlı yazma ve sıra kontrolü deneyi.");
                    postStmt.setInt(4, seqNumber);
                    postStmt.setObject(5, UUID.fromString(operationIds[i]));
                    postStmt.executeUpdate();

                    String selectIdTs = "SELECT id, last_updated FROM posts WHERE operation_id = ?";
                    try (PreparedStatement selStmt = leaderConn.prepareStatement(selectIdTs)) {
                        selStmt.setObject(1, UUID.fromString(operationIds[i]));
                        ResultSet rs = selStmt.executeQuery();
                        if (rs.next()) {
                            insertedPostIds[i] = rs.getInt(1);
                            leaderWriteTimes[i] = rs.getTimestamp(2);
                            startTimesMs[i] = leaderWriteTimes[i].getTime();
                        }
                    }

                    logStmt.setString(1, "posts");
                    logStmt.setObject(2, UUID.fromString(operationIds[i]));
                    logStmt.setInt(3, insertedPostIds[i]);
                    logStmt.setString(4, "CONCURRENT");
                    logStmt.setString(5, "INSERT");
                    logStmt.setInt(6, seqNumber);
                    logStmt.setTimestamp(7, leaderWriteTimes[i]);
                    logStmt.executeUpdate();

                    System.out.println("   -> Yazıldı: Seq " + seqNumber + " | Post ID: " + insertedPostIds[i]);
                }
            }
        } catch (SQLException e) {
            System.err.println("Leader'a yazarken hata oluştu: " + e.getMessage());
            return;
        }

        // ---------------------------------------------------------
        // ADIM 2 & 3: FOLLOWER'DAN PERİYODİK OKUMA VE SIRA (ORDER) KONTROLÜ
        // ---------------------------------------------------------
        Map<Integer, Long> detectTimes = new HashMap<>();
        Map<Integer, Timestamp> detectTimeStamps = new HashMap<>();
        List<Integer> arrivalOrder = new ArrayList<>();

        boolean outOfOrderDetected = false;
        long maxWaitMs = 60_000;
        long startPollTime = System.currentTimeMillis();

        System.out.println("\n🔍 FOLLOWER: Periyodik okuma başlatıldı. (Sıra tutarsızlığı aranıyor...)");

        StringBuilder inClause = new StringBuilder();
        for (int i = 0; i < totalPosts; i++) {
            inClause.append("?");
            if (i < totalPosts - 1) inClause.append(",");
        }
        String checkFollowerSql = "SELECT version FROM posts WHERE operation_id IN (" + inClause + ")";

        try (Connection followerConn = DatabaseManager.getFollowerConnection();
             PreparedStatement pstmt = followerConn.prepareStatement(checkFollowerSql)) {

            for (int i = 0; i < totalPosts; i++) {
                pstmt.setObject(i + 1, UUID.fromString(operationIds[i]));
            }

            while (detectTimes.size() < totalPosts && (System.currentTimeMillis() - startPollTime) < maxWaitMs) {
                ResultSet rs = pstmt.executeQuery();
                long pollTime = System.currentTimeMillis();
                Timestamp pollTs = new Timestamp(pollTime);

                List<Integer> newlySeenInThisPoll = new ArrayList<>();

                while (rs.next()) {
                    int seqNumber = rs.getInt("version");
                    if (!detectTimes.containsKey(seqNumber)) {
                        detectTimes.put(seqNumber, pollTime);
                        detectTimeStamps.put(seqNumber, pollTs);
                        arrivalOrder.add(seqNumber);
                        newlySeenInThisPoll.add(seqNumber);
                    }
                }

                for (int seq : newlySeenInThisPoll) {
                    long latency = pollTime - startTimesMs[seq - 1];
                    System.out.println("   ✅ Görüldü: Seq " + seq + " [+" + latency + "ms] (kendi yazılma zamanından itibaren)");

                    for (int priorSeq = 1; priorSeq < seq; priorSeq++) {
                        if (!detectTimes.containsKey(priorSeq)) {
                            System.out.println("   ⚠️ SIRA İHLALİ (OUT OF ORDER): Seq " + seq + " geldi, ama Seq " + priorSeq + " henüz Follower'da YOK!");
                            outOfOrderDetected = true;
                        }
                    }
                }

                if (detectTimes.size() < totalPosts) {
                    Thread.sleep(10);
                }
            }
        } catch (SQLException | InterruptedException e) {
            System.err.println("Follower okuma hatası: " + e.getMessage());
        }

        if (detectTimes.size() < totalPosts) {
            System.out.println("🚨 HATA: 60 saniye boyunca " + totalPosts + " postun tamamı Follower'a gelmedi!");
            return;
        }

        // ---------------------------------------------------------
        // ADIM 4: HER POST İÇİN LATENCY HESAPLAMA VE LOG GÜNCELLEME
        // ---------------------------------------------------------
        System.out.println("\n📊 SONUÇ: Concurrent Writes Deneyi Tamamlandı.");

        if (outOfOrderDetected) {
            System.out.println("❌ Başarısız: Asenkron replikasyon sıra tutarsızlığına (Out-of-Order) yol açtı!");
        } else {
            System.out.println("✅ Başarılı: Tüm postlar Follower'a liderdeki yazılma sırasıyla ulaştı.");
        }

        System.out.println("Varış Sırası: " + arrivalOrder);
        long totalElapsed = System.currentTimeMillis() - startTimesMs[0];
        System.out.println("⏳ İlk yazma ile tüm postların follower'da görülmesi arasındaki toplam süre: " + totalElapsed + "ms");

        try (Connection leaderConn = DatabaseManager.getLeaderConnection()) {
            String updateLogSql = "UPDATE replication_logs SET follower_write_time = ?, latency_ms = ? WHERE operation_id = ?";
            try (PreparedStatement pstmt = leaderConn.prepareStatement(updateLogSql)) {
                for (int i = 0; i < totalPosts; i++) {
                    int seqNumber = i + 1;
                    long latencyMs = detectTimes.get(seqNumber) - startTimesMs[i];
                    Timestamp followerTimeTs = detectTimeStamps.get(seqNumber);

                    pstmt.setTimestamp(1, followerTimeTs);
                    pstmt.setLong(2, latencyMs);
                    pstmt.setObject(3, UUID.fromString(operationIds[i]));
                    pstmt.addBatch();
                }
                pstmt.executeBatch();
            }
            System.out.println("📍 LEADER: Tüm 5 post için gecikmeler replication_logs tablosuna işlendi.");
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
        String insertUserSql = "INSERT INTO users (username, email, operation_id) VALUES ('concurrent_user', 'concurrent@test.com', ?)";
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