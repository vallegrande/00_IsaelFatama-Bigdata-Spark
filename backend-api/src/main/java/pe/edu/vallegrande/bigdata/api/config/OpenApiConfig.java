package pe.edu.vallegrande.bigdata.api.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI apiDocumentation() {
        return new OpenAPI().info(new Info()
                .title("ValleGrande Big Data API")
                .version("1.0.0")
                .description("Lanzar jobs de spark, consultar ejecuciones y resultados de manera remota")
        );
    }
}
