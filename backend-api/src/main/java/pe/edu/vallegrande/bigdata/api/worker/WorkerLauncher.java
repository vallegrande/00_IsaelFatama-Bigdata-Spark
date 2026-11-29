package pe.edu.vallegrande.bigdata.api.worker;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import pe.edu.vallegrande.bigdata.api.config.AppProperties;
import pe.edu.vallegrande.bigdata.contracts.JobType;
import pe.edu.vallegrande.bigdata.contracts.WorkerProtocol;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

@Component
@RequiredArgsConstructor
public class WorkerLauncher {

    private static final String DEFAULT_THERSHOLD = "0.05";

    private final AppProperties properties;

    public Path jar(JobType type) {
        return properties.modulesDirectory().resolve(type.module()).resolve("target").resolve(type.jar());
    }

    public boolean isBuilt(JobType type){
        return Files.isRegularFile(jar(type));
    }

    public int run(JobType type, Path input, Path output) throws IOException, InterruptedException {
        Files.createDirectories(output);

        List<String> command = new ArrayList<>();
        command.add(properties.javaCommand());
        command.addAll(properties.jvmOptions());
        command.add("-jar");
        command.add(jar(type).toAbsolutePath().toString());
        command.add(input.toAbsolutePath().toString());
        command.add(output.toAbsolutePath().toString());
        command.add(DEFAULT_THERSHOLD);

        Process process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(output.resolve(WorkerProtocol.LOG_FILE).toFile())
                .start();
        return process.waitFor();
    }
}
