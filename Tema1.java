import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import com.fasterxml.jackson.databind.*;

public class Tema1 {
    public static Set<String> forCategory;
    public static Set<String> forLanguages;
    public static Set<String> linkingWords;

    public static class ThreadResult {
        Map<String, List<String>> categoryUuid = new HashMap<>();
        Map<String, List<String>> languageUuid = new HashMap<>();
        Map<String, Integer> numWords = new HashMap<>();
        Map<String, Integer> numAuthors = new HashMap<>();
    }

    public static void main(String[] args) throws Exception {
        int numThreads = Integer.parseInt(args[0]);
        Path articlesPath = Paths.get(args[1]);
        Path inputsPath = Paths.get(args[2]);

        List<String> inpLines = Utils.readFile(inputsPath, false);
        if (!inpLines.isEmpty()) {
            try {
                Integer.parseInt(inpLines.get(0));
                inpLines = inpLines.subList(1, inpLines.size());
            } catch (NumberFormatException e) {}
        }

        Path inputsDir = inputsPath.getParent() != null ? inputsPath.getParent() : Paths.get(".");
        Path articlesDir = articlesPath.getParent() != null ? articlesPath.getParent() : Paths.get(".");

        forLanguages = new HashSet<>(Utils.readFile(Utils.findPath(inputsDir, inpLines.get(0)), true));
        forCategory = new HashSet<>(Utils.readFile(Utils.findPath(inputsDir, inpLines.get(1)), true));
        List<String> toLink = Utils.readFile(Utils.findPath(inputsDir, inpLines.get(2)), true);
        linkingWords = toLink.stream().map(String::toLowerCase).collect(Collectors.toSet());
        List<String> articleFiles = Utils.readFile(articlesPath, true);
        List<Path> articlePaths = articleFiles.stream().map(s -> articlesDir.resolve(s).normalize()).collect(Collectors.toList());

        ExecutorService pool = Executors.newFixedThreadPool(numThreads);
        List<Article> allArticles = fileParser(pool, articlePaths);
        List<Article> uniqueArticles = filterDupes(pool, allArticles, numThreads);
        int numDupes = allArticles.size() - uniqueArticles.size();
        ThreadResult rez = shareArticles(pool, uniqueArticles, numThreads);
        pool.shutdown();

        Utils.categoryOrLanguageTxts(rez.categoryUuid);
        Utils.categoryOrLanguageTxts(rez.languageUuid);
        allArticles(uniqueArticles);
        keywordsCount(rez.numWords);
        reports(uniqueArticles, rez, numDupes);
    }

    private static List<Article> fileParser(ExecutorService pool, List<Path> paths) {
        ObjectMapper mapper = new ObjectMapper();
        List<CompletableFuture<List<Article>>> futures = new ArrayList<>();

        for (Path p : paths) {
            CompletableFuture<List<Article>> future = new CompletableFuture<>();
            pool.submit(() -> {
                List<Article> rez = jsonParserForArticle(p, mapper);
                future.complete(rez);});
            futures.add(future);
        }

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        List<Article> rezFinal = new ArrayList<>();
        for (CompletableFuture<List<Article>> f : futures) rezFinal.addAll(f.join());
        return rezFinal;
    }

    private static List<Article> filterDupes(ExecutorService pool, List<Article> articles, int threads) {
        ConcurrentHashMap<String, AtomicInteger> numUuid = new ConcurrentHashMap<>(), numTitles = new ConcurrentHashMap<>();

        int chunk = Math.max(1, (articles.size() + threads - 1)/threads);
        List<CompletableFuture<Void>> futures = new ArrayList<>();

        for (int i = 0; i < articles.size(); i = i + chunk) {
            List<Article> divided = articles.subList(i, Math.min(i + chunk, articles.size()));

            CompletableFuture<Void> future = new CompletableFuture<>();

            pool.submit(() -> {
                for (Article a : divided) {
                    numUuid.computeIfAbsent(a.uuid, val -> new AtomicInteger(0)).incrementAndGet();
                    numTitles.computeIfAbsent(a.title, val -> new AtomicInteger(0)).incrementAndGet();
                }
                future.complete(null);});
            futures.add(future);
        }

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

        List<Article> unique = new ArrayList<>(articles.size());
        for (Article a : articles)
            if (numUuid.get(a.uuid).get() == 1 && numTitles.get(a.title).get() == 1) unique.add(a);
        return unique;
    }

    private static ThreadResult shareArticles(ExecutorService pool, List<Article> articles, int threads) {
        int chunk = Math.max(1, (articles.size() + threads - 1)/threads);
        List<CompletableFuture<ThreadResult>> futures = new ArrayList<>();

        for (int i = 0; i < articles.size(); i = i + chunk) {
            List<Article> divided = articles.subList(i, Math.min(i + chunk, articles.size()));

            CompletableFuture<ThreadResult> future = new CompletableFuture<>();

            pool.submit(() -> {
                ThreadResult rez = workingThread(divided);
                future.complete(rez);});
            futures.add(future);
        }

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

        ThreadResult rezFinal = new ThreadResult();
        for (CompletableFuture<ThreadResult> f : futures) {
            ThreadResult combThreads = f.join();
            combThreads.categoryUuid.forEach((k, v) -> rezFinal.categoryUuid.computeIfAbsent(k, x -> new ArrayList<>()).addAll(v));
            combThreads.languageUuid.forEach((k, v) -> rezFinal.languageUuid.computeIfAbsent(k, x -> new ArrayList<>()).addAll(v));
            combThreads.numWords.forEach((k, v) -> rezFinal.numWords.merge(k, v, Integer::sum));
            combThreads.numAuthors.forEach((k, v) -> rezFinal.numAuthors.merge(k, v, Integer::sum));
        }
        return rezFinal;
    }

    private static ThreadResult workingThread(List<Article> articles) {
        ThreadResult rez = new ThreadResult();
        for (Article art : articles) {
            updateAuthor(art, rez);
            updateLanguage(art, rez);
            updateCategory(art, rez);
            updateKeyword(art, rez);
        }
        return rez;
    }

    private static void updateAuthor(Article art, ThreadResult rez) {
        rez.numAuthors.merge(art.author, 1, Integer::sum);
    }

    private static void updateCategory(Article art, ThreadResult rez) {
        Set<String> categs = new HashSet<>();
        for (String c : art.categories)
            if (forCategory.contains(c)) {
                String norm = Utils.normalizedCategoryName(c);
                if (categs.add(norm)) rez.categoryUuid.computeIfAbsent(norm, k -> new ArrayList<>()).add(art.uuid);
            }
    }

    private static void updateLanguage(Article art, ThreadResult rez) {
        if (forLanguages.contains(art.language)) rez.languageUuid.computeIfAbsent(art.language, k -> new ArrayList<>()).add(art.uuid);
    }

    private static void updateKeyword(Article art, ThreadResult rez) {
        if (!"english".equals(art.language)) return;

        Set<String> uniqueWords = new HashSet<>();
        String low = art.text.toLowerCase();
        String[] tkns = low.split("\\s+");

        for (String t : tkns) {
            String keyw = isLetter(t);
            if (validKeyword(keyw)) uniqueWords.add(keyw);
        }

        for (String keyw : uniqueWords) rez.numWords.merge(keyw, 1, Integer::sum);
    }

    private static String isLetter(String word) {
        StringBuilder s = new StringBuilder();
        for (int i = 0; i < word.length(); i++) {
            char c = word.charAt(i);
            if (c >= 'a' && c <= 'z') s.append(c);
        }
        return s.toString();
    }

    private static boolean validKeyword(String word) {
        return !word.isEmpty() && !linkingWords.contains(word);
    }

    private static List<Article> jsonParserForArticle(Path path, ObjectMapper mapper) {
        List<Article> list = new ArrayList<>();
        try (InputStream is = Files.newInputStream(path)) {
            JsonNode root = mapper.readTree(is);
            for (JsonNode r : root) addIfTrue(list, r);
        } catch (IOException e) {}
        return list;
    }

    private static void addIfTrue(List<Article> list, JsonNode n) {
        Article art = new Article();
        art.uuid = n.path("uuid").asText(null);
        art.title = n.path("title").asText(null);
        art.author = n.path("author").asText("");
        art.url = n.path("url").asText("");
        art.text = n.path("text").asText("");
        art.published = n.path("published").asText(null);
        art.language = n.path("language").asText("");

        JsonNode categs = n.path("categories");
        for (JsonNode c : categs) art.categories.add(c.asText());

        if (art.uuid != null && art.title != null && art.published != null) list.add(art);
    }

    private static void allArticles(List<Article> articles) throws IOException {
        articles.sort((a1, a2) -> {
            int cmp = a2.published.compareTo(a1.published);
            return cmp != 0 ? cmp : a1.uuid.compareTo(a2.uuid);
        });
        try (BufferedWriter bw = Files.newBufferedWriter(Paths.get("all_articles.txt"))) {
            for (Article art : articles) {
                bw.write(art.uuid + " " + art.published);
                bw.newLine();
            }
        }
    }

    private static void keywordsCount(Map<String, Integer> counts) throws IOException {
        List<Map.Entry<String, Integer>> sorting = new ArrayList<>(counts.entrySet());
        sorting.sort((e1, e2) -> {
            int cmp = e2.getValue().compareTo(e1.getValue());
            return cmp != 0 ? cmp : e1.getKey().compareTo(e2.getKey());
        });
        try (BufferedWriter bw = Files.newBufferedWriter(Paths.get("keywords_count.txt"))) {
            for (var e : sorting) {
                bw.write(e.getKey() + " " + e.getValue());
                bw.newLine();
            }
        }
    }

    private static void reports(List<Article> articles, ThreadResult rez, int dupes) throws IOException {
        String bestAuthor = ""; int maxAuthor = -1;
        for (var e : rez.numAuthors.entrySet())
            if (e.getValue() > maxAuthor || (e.getValue() == maxAuthor && e.getKey().compareTo(bestAuthor) < 0)) {
                maxAuthor = e.getValue();
                bestAuthor = e.getKey();
            }

        String topLanguage = Utils.getTopCategoryLanguage(rez.languageUuid), topCategory = Utils.getTopCategoryLanguage(rez.categoryUuid), topKw = "";
        int maxKeywordEn = 0;
        for (var e : rez.numWords.entrySet()) {
            if (e.getValue() > maxKeywordEn || (e.getValue() == maxKeywordEn && e.getKey().compareTo(topKw) < 0)) {
                maxKeywordEn = e.getValue();
                topKw = e.getKey();
            }
        }

        String date = "", link = "";
        if (!articles.isEmpty()) {
            date = articles.get(0).published;
            link = articles.get(0).url;
        }

        List<String> lines = Arrays.asList(
                "duplicates_found - " + dupes, "unique_articles - " + articles.size(),
                "best_author - " + bestAuthor + " " + maxAuthor, "top_language - " + topLanguage + " " + (topLanguage.isEmpty() ? 0 : rez.languageUuid.get(topLanguage).size()),
                "top_category - " + topCategory + " " + (topCategory.isEmpty() ? 0 : rez.categoryUuid.get(topCategory).size()),
                "most_recent_article - " + date + " " + link, "top_keyword_en - " + topKw + " " + maxKeywordEn
        );
        Files.write(Paths.get("reports.txt"), lines);
    }
}
