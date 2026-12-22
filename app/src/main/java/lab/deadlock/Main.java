package lab.deadlock;

import lab.deadlock.config.AppConfig;

/** Точка входа. Ошибки подготовки, мониторинга или проверки завершают процесс с ненулевым кодом. */
public final class Main {
    public static void main(String[] args) throws Exception {
        new ExperimentRunner().run(AppConfig.parse(System.getenv(), args));
    }
}
