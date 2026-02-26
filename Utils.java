import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Collectors;

public class Utils {

    public static Path findPath(Path director, String lines) {
        return director.resolve(lines).normalize();
    }

    public static List<String> readFile(Path path, boolean startsWithNum) {
        if (!Files.exists(path)) return Collections.emptyList();
        try {
            List<String> lines = Files.readAllLines(path).stream().map(String::trim).filter(s -> !s.isEmpty()).collect(Collectors.toList());
            if (startsWithNum) try {
                    Integer.parseInt(lines.get(0));
                    return lines.subList(1, lines.size());
                } catch (NumberFormatException e) { return lines; }
            return lines;
        } catch (IOException e) { return Collections.emptyList(); }
    }

    public static void writingSorted(String name, List<String> lines) {
        Collections.sort(lines);
        try {
            Files.write(Paths.get(name), lines);
        } catch (IOException e) { e.printStackTrace(); }
    }

    public static void categoryOrLanguageTxts(Map<String, List<String>> txt) {
        txt.forEach((name, uuids) -> writingSorted(name + ".txt", uuids));
    }

    public static String normalizedCategoryName(String category) {
        return category.replace(",", "").trim().replaceAll(" ", "_");
    }

    public static String getTopCategoryLanguage(Map<String, List<String>> map) {
        int max = -1;
        String top = "";
        for (Map.Entry<String, List<String>> e : map.entrySet()) {
            int verif = e.getValue().size();
            if (verif > max || (verif == max && e.getKey().compareTo(top) < 0)) {
                max = verif;
                top = e.getKey();
            }
        }
        return top;
    }
}