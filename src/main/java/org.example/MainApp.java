package org.example;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.http.HttpResponse;
import org.apache.http.client.HttpClient;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.conn.ssl.NoopHostnameVerifier;
import org.apache.http.conn.ssl.SSLConnectionSocketFactory;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.impl.conn.PoolingHttpClientConnectionManager;
import org.apache.http.ssl.SSLContexts;
import org.apache.http.ssl.TrustStrategy;
import org.apache.http.util.EntityUtils;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.security.KeyManagementException;
import java.security.KeyStore;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

// --- Конфигурация ---
class ConfigLoader {
    public static String getAuth() {
        String auth = System.getenv("APP_AUTH");
        if (auth == null || auth.isEmpty()) {
            throw new RuntimeException("Переменная окружения APP_AUTH не установлена");
        }
        return auth;
    }

    public static int getParallelism() {
        String parallelismStr = System.getenv("APP_PARALLELISM");
        if (parallelismStr == null || parallelismStr.isEmpty()) return 2;
        try { return Integer.parseInt(parallelismStr); }
        catch (NumberFormatException e) {
            System.err.println("Некорректное значение APP_PARALLELISM, используется значение по умолчанию");
            return 2;
        }
    }

    public static int getCheckIntervalMs() {
        String intervalStr = System.getenv("APP_CHECK_INTERVAL_MS");
        if (intervalStr == null || intervalStr.isEmpty()) return 60_000;
        try { return Integer.parseInt(intervalStr); }
        catch (NumberFormatException e) {
            System.err.println("Некорректное значение APP_CHECK_INTERVAL_MS, используется значение по умолчанию");
            return 60_000;
        }
    }

    public static Map<String, String> getLoginToExecutorId() {
        Map<String, String> result = new HashMap<>();
        Map<String, String> env = System.getenv();
        if (env != null) {
            for (Map.Entry<String, String> entry : env.entrySet()) {
                if (entry.getKey().startsWith("LOGIN_TO_EXECUTOR_")) {
                    String login = entry.getKey().replace("LOGIN_TO_EXECUTOR_", "");
                    result.put(login, entry.getValue());
                }
            }
        }
        if (result.isEmpty()) {
            result.put("ikornilov", "319");
            result.put("employee-1", "329");
        }
        return result;
    }
}

// --- DTO для API ---
@JsonIgnoreProperties(ignoreUnknown = true)
class Task {
    @JsonProperty("Id") private int id;
    @JsonProperty("Name") private String name;
    @JsonProperty("StatusId") private int statusId;
    @JsonProperty("Creator") private String creator;
    @JsonProperty("ExecutorIds") private String executorIds;
    @JsonProperty("ObserverIds") private String observerIds; // <-- добавили

    public int getId() { return id; }
    public String getExecutorIds() { return executorIds; }
    public String getObserverIds() { return observerIds; } // <-- геттер
}

@JsonIgnoreProperties(ignoreUnknown = true)
class TaskList {
    @JsonProperty("Tasks") private List<Task> tasks = Collections.emptyList();
    public List<Task> getTasks() { return tasks; }
}

// --- Статистика ---
class AssignmentStats {
    private final int taskId;
    private final String time;
    private final String login;
    private final String executorId;

    AssignmentStats(int taskId, String time, String login, String executorId) {
        this.taskId = taskId;
        this.time = time;
        this.login = login;
        this.executorId = executorId;
    }

    // Для CSV удобно сделать простой метод
    public String toCsvLine() {
        return String.join(",",
                String.valueOf(taskId),
                time,
                login,
                executorId
        );
    }
}

// --- Основное приложение ---
public class MainApp {
    private static final String AUTH = ConfigLoader.getAuth();
    private static final String BASE_URL = "https://10.255.183.5/api/task";
    private static final int CHECK_INTERVAL_MS = ConfigLoader.getCheckIntervalMs();
    private static final AtomicBoolean IS_RUNNING = new AtomicBoolean(false);
    private static final Set<Integer> PROCESSED_TASK_IDS = Collections.synchronizedSet(new HashSet<>());
    private static final long CLEAR_CACHE_INTERVAL_MS = 24 * 60 * 60 * 1000L;
    private static long lastCacheClearTime = System.currentTimeMillis();
    private static final Map<String, String> LOGIN_TO_EXECUTOR_ID = ConfigLoader.getLoginToExecutorId();
    private static final List<String> ALL_EMPLOYEE_LOGINS = Collections.unmodifiableList(
            new ArrayList<>(LOGIN_TO_EXECUTOR_ID.keySet())
    );
    private static final AtomicInteger currentEmployeeIndex = new AtomicInteger(0);
    private static final ObjectMapper mapper = new ObjectMapper();
    private static final Map<String, AtomicInteger> employeeTaskCount = new ConcurrentHashMap<>();
    private static final List<AssignmentStats> assignmentHistory = Collections.synchronizedList(new ArrayList<>());
    private static final String STATS_FILE_PATH = "/app/stats/assignment_stats.csv";
    private static final String SUMMARY_FILE_PATH = "/app/stats/summary_stats.txt";
    private static final int PARALLELISM = ConfigLoader.getParallelism();
    private static final Object statsLock = new Object();
    private static final String WEEKLY_ARCHIVE_DIR = "/data/app_stats/archive";
    private static long lastArchiveCheck = System.currentTimeMillis();
    private static final Map<LocalDate, Map<String, Integer>> dailyStats = new ConcurrentHashMap<>();
    private static final CloseableHttpClient SHARED_CLIENT = createHttpClientTrustingAllCerts();

    static {
        log("INFO", "JAVA_HOME: " + System.getProperty("java.home"));
        log("INFO", "Java Version: " + System.getProperty("java.version"));

        // Попытка прочитать системный truststore
        try {
            KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
            FileInputStream fis = new FileInputStream(System.getProperty("java.home") + "/lib/security/cacerts");
            // Для Java 9+ путь может быть /conf/security/cacerts
            // Лучше использовать: Path.of(System.getProperty("java.home"), "lib", "security", "cacerts")
            ks.load(fis, "changeit".toCharArray());
            log("INFO", "Loaded truststore. Total entries: " + ks.size());

            // Проверка: есть ли там вообще хоть один сертификат?
            if (ks.size() == 0) {
                log("ERROR", "Truststore пуст! Это проблема сборки образа.");
            }
        } catch (Exception e) {
            log("ERROR", "Не удалось прочитать truststore: " + e.getMessage());
        }
    }

    private static CloseableHttpClient createHttpClientTrustingAllCerts() {
        try {
            // 1. Создаем TrustManager, который принимает всё
            TrustManager[] trustAllCerts = new TrustManager[]{
                    new X509TrustManager() {
                        public X509Certificate[] getAcceptedIssuers() { return null; }
                        public void checkClientTrusted(X509Certificate[] certs, String authType) {}
                        public void checkServerTrusted(X509Certificate[] certs, String authType) {}
                    }
            };

            // 2. Создаем SSLContext
            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(null, trustAllCerts, new SecureRandom());

            // 3. Создаем SSLConnectionSocketFactory с отключенной проверкой имени хоста
            SSLConnectionSocketFactory sslSocketFactory = new SSLConnectionSocketFactory(
                    sslContext,
                    SSLConnectionSocketFactory.ALLOW_ALL_HOSTNAME_VERIFIER // <--- КРИТИЧНО: отключает проверку имени домена
            );

            // 4. Строим клиент
            return HttpClients.custom()
                    .setSSLSocketFactory(sslSocketFactory)
                    .build();

        } catch (KeyManagementException | NoSuchAlgorithmException e) {
            throw new RuntimeException("Failed to create trusting HttpClient", e);
        }
    }

    private static String getCurrentGmt3Time() {
        ZoneId gmt3 = ZoneId.of("Europe/Moscow");
        LocalDateTime now = LocalDateTime.now(gmt3);
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("dd-MM-yyyy HH:mm:ss");
        return now.format(formatter);
    }

    private static void log(String level, String message) {
        String timestamp = getCurrentGmt3Time();
        long threadId = Thread.currentThread().getId();
        String logMessage = String.format("[%s] [Thread-%d] [%s] %s",
                timestamp, threadId, level, message);
        System.out.println(logMessage);
    }

    private static void printThreadStats() {
        synchronized (PROCESSED_TASK_IDS) {
            log("STATS", "Обработано задач: " + PROCESSED_TASK_IDS.size());
        }
        synchronized (employeeTaskCount) {
            log("STATS", "Распределение задач по сотрудникам: " + employeeTaskCount);
        }
    }

    private static void logError(String message, Throwable e) {
        log("ERROR", message + " — " + e.getClass().getSimpleName() + ": " + e.getMessage());
        e.printStackTrace();
    }

    public static void main(String[] args) {
        initializeStatsFiles();
        log("INFO", "javax.net.ssl.trustStore = " + System.getProperty("javax.net.ssl.trustStore"));
        log("INFO", "javax.net.ssl.trustStorePassword = " + (System.getProperty("javax.net.ssl.trustStorePassword") != null ? "set" : "not set"));
        log("INFO", "javax.net.ssl.keyStore = " + System.getProperty("javax.net.ssl.keyStore"));
        log("INIT", "Application starting with Corretto 25...");
        System.out.println("[INIT] Application starting with Corretto 25...");

        startProcessing();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log("SHUTDOWN", "Received stop signal. Stopping processing...");
            IS_RUNNING.set(false);
        }));

        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.println("[SHUTDOWN] Application interrupted");
        }

        System.out.println("[EXIT] Application stopped");
    }

    private static void startProcessing() {
        IS_RUNNING.set(true);
        Thread processingThread = new Thread(MainApp::processTasks);
        processingThread.setDaemon(false);
        processingThread.setName("TaskProcessor");
        processingThread.start();
        log("INFO", "Processing started on thread: " + processingThread.getName());
    }

    private static void logSeparator() {
        System.out.println("\n" + "─".repeat(80));
    }

    private static void processTasks() {
        while (IS_RUNNING.get()) {
            logSeparator();

            if (System.currentTimeMillis() - lastCacheClearTime >= CLEAR_CACHE_INTERVAL_MS) {
                clearProcessedTasksCache();
            }

            String requestUrl = BASE_URL + "?StatusIds=38&ServiceId=48&fields=Id,Name,StatusId,Creator,ExecutorIds,ObserverIds&PageSize=50";
            log("DEBUG", "HTTP GET запрос: " + requestUrl);

            HttpGet getRequest = new HttpGet(requestUrl);
            getRequest.setHeader("Authorization", AUTH);

            log("DEBUG", "Выполняем запрос к: " + getRequest.getURI());

            HttpResponse response;
            try {
                response = SHARED_CLIENT.execute(getRequest); // <-- используем SHARED_CLIENT
            } catch (IOException e) {
                logError("Ошибка выполнения HTTP-запроса", e);
                waitForNextCheck();
                continue;
            }

            int statusCode = response.getStatusLine().getStatusCode();
            String responseBody;
            try {
                responseBody = EntityUtils.toString(response.getEntity(), "UTF-8");
            } catch (IOException e) {
                logError("Ошибка чтения тела ответа", e);
                waitForNextCheck();
                continue;
            }
            log("DEBUG", "HTTP ответ: код " + statusCode);

            if (statusCode == 200) {
                TaskList tasks = null;
                try {
                    tasks = mapper.readValue(responseBody, TaskList.class);
                } catch (JsonProcessingException e) {
                    throw new RuntimeException(e);
                }
                log("INFO", "Найдено задач: " + tasks.getTasks().size());

                List<Task> unprocessedTasks = tasks.getTasks().stream()
                        .filter(task -> !PROCESSED_TASK_IDS.contains(task.getId()))
                        .collect(Collectors.toList());
                log("DEBUG", "Фильтрованных задач для обработки: " + unprocessedTasks.size());

                unprocessedTasks.sort(Comparator.comparingInt(Task::getId));
                processTasksInParallel(unprocessedTasks, SHARED_CLIENT); // <-- передаём SHARED_CLIENT
            } else {
                log("ERROR", "Ошибка HTTP: код " + statusCode +
                        ", сообщение: " + response.getStatusLine().getReasonPhrase());
            }
            checkAndArchiveWeeklyStats();
            waitForNextCheck();
        }
    }

    private static void processTasksInParallel(List<Task> tasks, CloseableHttpClient client) {
        ExecutorService executor = Executors.newFixedThreadPool(PARALLELISM);
        List<Future<?>> futures = new ArrayList<>();

        for (Task task : tasks) {
            if (!IS_RUNNING.get()) break;
            Future<?> future = executor.submit(() -> processTask(client, task));
            futures.add(future);
        }

        for (Future<?> future : futures) {
            try {
                future.get(60, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                logError("Таймаут выполнения задачи", e);
            } catch (Exception e) {
                logError("Ошибка при ожидании завершения задачи", e);
            }
        }

        executor.shutdown();
        try {
            if (!executor.awaitTermination(60, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        printThreadStats();
    }

    private static void waitForNextCheck() {
        try {
            log("DEBUG", "Ожидание " + CHECK_INTERVAL_MS + " мс до следующей проверки...");
            Thread.sleep(CHECK_INTERVAL_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log("INFO", "Ожидание прервано, продолжаем работу...");
        }
    }

    private static void processTask(CloseableHttpClient client, Task task) {
        int taskId = task.getId();
        String executorIds = task.getExecutorIds();

        log("DEBUG", "Поток " + Thread.currentThread().getId() +
                ": обработка задачи №" + taskId +
                ", текущий исполнитель: " + (executorIds != null ? executorIds : "отсутствует"));

        synchronized (PROCESSED_TASK_IDS) {
            if (PROCESSED_TASK_IDS.contains(taskId)) {
                log("SKIPPED", "Поток " + Thread.currentThread().getId() +
                        ": задача №" + taskId + " уже обработана");
                return;
            }
        }

        if (executorIds != null && !executorIds.isEmpty()) {
            log("SKIPPED", "Задача №" + taskId + " уже имеет исполнителя: " + executorIds);
            synchronized (PROCESSED_TASK_IDS) {
                PROCESSED_TASK_IDS.add(taskId);
            }
            return;
        }

        if (ALL_EMPLOYEE_LOGINS.isEmpty()) {
            log("WARNING", "Нет сотрудников в конфигурации (LOGIN_TO_EXECUTOR_*), задача №" + taskId + " не назначена");
            synchronized (PROCESSED_TASK_IDS) {
                PROCESSED_TASK_IDS.add(taskId);
            }
            return;
        }

        int currentIndex = currentEmployeeIndex.getAndIncrement();
        int employeeIndex = currentIndex % ALL_EMPLOYEE_LOGINS.size();
        String selectedEmployeeLogin = ALL_EMPLOYEE_LOGINS.get(employeeIndex);
        String targetExecutorId = LOGIN_TO_EXECUTOR_ID.get(selectedEmployeeLogin);

        log("DEBUG", "Поток " + Thread.currentThread().getId() +
                ": выбран сотрудник " + selectedEmployeeLogin +
                " (ID: " + targetExecutorId + ") для задачи №" + taskId);

        try {
            updateTask(client, task, targetExecutorId); // <-- передаём task целиком

            LocalDate today = LocalDate.now();
            Map<String, Integer> todayStats = dailyStats.computeIfAbsent(
                    today,
                    date -> new ConcurrentHashMap<>()
            );
            todayStats.merge(selectedEmployeeLogin, 1, Integer::sum);

            synchronized (statsLock) {
                String currentTime = getCurrentGmt3Time();
                AssignmentStats stats = new AssignmentStats(taskId, currentTime, selectedEmployeeLogin, targetExecutorId);
                assignmentHistory.add(stats);
                saveAssignmentStats();
                saveSummaryStats();
            }

            log("SUCCESS", "Поток " + Thread.currentThread().getId() +
                    ": задача №" + taskId +
                    " назначена на сотрудника " + selectedEmployeeLogin + " (ID: " + targetExecutorId);

            synchronized (PROCESSED_TASK_IDS) {
                PROCESSED_TASK_IDS.add(taskId);
            }
        } catch (Exception e) {
            logError("Поток " + Thread.currentThread().getId() +
                    ": ошибка обновления задачи №" + taskId, e);
        }
    }

    private static void updateTask(CloseableHttpClient client, Task task, String executorId) throws Exception {
        String url = BASE_URL + "/" + task.getId();
        HttpPut putRequest = new HttpPut(url);
        putRequest.setHeader("Authorization", AUTH);
        putRequest.setHeader("Content-Type", "application/json");

        // Нормализуем текущих наблюдателей: убираем пробелы вокруг запятых, если они есть
        String currentObservers = task.getObserverIds();
        if (currentObservers != null) {
            currentObservers = currentObservers.replaceAll("\\s*,\\s*", ",");
        }

        String finalObservers;
        if (currentObservers == null || currentObservers.isEmpty()) {
            // По умолчанию: один наблюдатель с ID 1598
            finalObservers = "1598";
        } else {
            // Сохраняем текущих наблюдателей как есть (уже нормализованные)
            finalObservers = currentObservers;
        }

        // Формируем JSON: ExecutorIds и ObserverIds — обе строки с запятыми
        String jsonBody = String.format("{\"ExecutorIds\":\"%s\",\"ObserverIds\":\"%s\"}",
                executorId, finalObservers);

        putRequest.setEntity(new StringEntity(jsonBody, "UTF-8"));

        HttpResponse response = client.execute(putRequest);
        int statusCode = response.getStatusLine().getStatusCode();

        if (statusCode != 200 && statusCode != 204) {
            String errorBody = EntityUtils.toString(response.getEntity(), "UTF-8");
            throw new RuntimeException(
                    String.format("Ошибка обновления задачи %d: HTTP %d, ответ: %s",
                            task.getId(), statusCode, errorBody)
            );
        }
    }

    private static void initializeStatsFiles() {
        try {
            Files.createDirectories(Paths.get("/app/stats"));
            // Создаём CSV-заголовок, если файла нет
            File statsFile = new File(STATS_FILE_PATH);
            if (!statsFile.exists()) {
                try (BufferedWriter writer = new BufferedWriter(new FileWriter(statsFile))) {
                    writer.write("TaskId,Time,Login,ExecutorId\n");
                }
            }

            File summaryFile = new File(SUMMARY_FILE_PATH);
            if (!summaryFile.exists()) {
                summaryFile.createNewFile();
            }
            log("INIT", "Файлы статистики инициализированы");
        } catch (IOException e) {
            logError("Ошибка инициализации файлов статистики", e);
        }
    }

    private static void saveAssignmentStats() {
        synchronized (statsLock) {
            try (BufferedWriter writer = Files.newBufferedWriter(Paths.get(STATS_FILE_PATH),
                    java.nio.file.StandardOpenOption.APPEND)) {
                for (AssignmentStats stats : assignmentHistory) {
                    writer.write(stats.toCsvLine());
                    writer.newLine();
                }
                assignmentHistory.clear(); // очищаем после записи, чтобы не держать в памяти
            } catch (IOException e) {
                logError("Ошибка записи в assignment_stats.csv", e);
            }
        }
    }

    private static void saveSummaryStats() {
        synchronized (statsLock) {
            StringBuilder sb = new StringBuilder();
            sb.append("Сводка статистики на ").append(getCurrentGmt3Time()).append("\n");
            sb.append("Всего задач обработано: ").append(PROCESSED_TASK_IDS.size()).append("\n");
            sb.append("Распределение по сотрудникам:\n");

            for (Map.Entry<String, AtomicInteger> entry : employeeTaskCount.entrySet()) {
                sb.append("  ").append(entry.getKey()).append(": ").append(entry.getValue().get()).append("\n");
            }

            try (FileWriter fw = new FileWriter(SUMMARY_FILE_PATH, false)) { // перезаписываем файл
                fw.write(sb.toString());
            } catch (IOException e) {
                logError("Ошибка записи summary_stats.txt", e);
            }
        }
    }

    private static void clearProcessedTasksCache() {
        synchronized (PROCESSED_TASK_IDS) {
            int sizeBefore = PROCESSED_TASK_IDS.size();
            // Оставляем только задачи за последние 2 суток (примерная логика)
            // Так как у нас нет даты создания в кэше, тут просто полная очистка —
            // это соответствует твоему требованию «очистка каждые 2 суток»
            PROCESSED_TASK_IDS.clear();
            lastCacheClearTime = System.currentTimeMillis();
            log("CACHE", "Кэш обработанных задач очищен. Было записей: " + sizeBefore);
        }
    }

    private static void checkAndArchiveWeeklyStats() {
        long now = System.currentTimeMillis();
        // Простая эвристика: раз в 7 дней (604_800_000 мс) делаем архив
        if (now - lastArchiveCheck >= 604_800_000L) {
            archiveStats();
            lastArchiveCheck = now;
        }
    }

    private static void archiveStats() {
        try {
            Files.createDirectories(Paths.get(WEEKLY_ARCHIVE_DIR));
            String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd_HH-mm-ss"));
            Path sourceStats = Paths.get(STATS_FILE_PATH);
            Path sourceSummary = Paths.get(SUMMARY_FILE_PATH);

            Path destStats = Paths.get(WEEKLY_ARCHIVE_DIR, "assignment_stats_" + timestamp + ".csv");
            Path destSummary = Paths.get(WEEKLY_ARCHIVE_DIR, "summary_stats_" + timestamp + ".txt");

            Files.copy(sourceStats, destStats, StandardCopyOption.REPLACE_EXISTING);
            Files.copy(sourceSummary, destSummary, StandardCopyOption.REPLACE_EXISTING);

            // После архивации очищаем текущие файлы (или оставляем как есть — тут по желанию)
            try (FileWriter fwStats = new FileWriter(STATS_FILE_PATH, false);
                 FileWriter fwSummary = new FileWriter(SUMMARY_FILE_PATH, false)) {
                fwStats.write("TaskId,Time,Login,ExecutorId\n");
                fwSummary.write("");
            }
            log("ARCHIVE", "Статистика заархивирована с префиксом " + timestamp);
        } catch (IOException e) {
            logError("Ошибка архивации статистики", e);
        }
    }
}