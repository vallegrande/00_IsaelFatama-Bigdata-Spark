package pe.edu.vallegrande.bigdata.api.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.nio.file.Path;
import java.util.List;

@ConfigurationProperties("bigdata")
public record AppProperties (Path jobsDirectory, Path datasetsDirectory, Path modulesDirectory, String javaCommand,
                             List<String> jvmOptions, List<String> allowedOrigins) {
}
