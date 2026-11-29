package pe.edu.vallegrande.bigdata.api.config;

import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.config.CorsRegistry;
import org.springframework.web.reactive.config.WebFluxConfigurer;
import pe.edu.vallegrande.bigdata.api.constant.ApiPaths;

@Configuration
@RequiredArgsConstructor
public class CorsConfig implements WebFluxConfigurer {

    private final AppProperties properties;

    @Override
    public void addCorsMappings(CorsRegistry registry){
        registry.addMapping(ApiPaths.ALL)
                .allowedOrigins(properties.allowedOrigins().toArray(String[]::new))
                .allowedMethods("GET", "POST");
    }
}
