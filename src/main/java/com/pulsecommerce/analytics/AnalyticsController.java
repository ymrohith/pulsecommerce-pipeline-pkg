package com.pulsecommerce.analytics;

import com.pulsecommerce.analytics.dto.ProductCount;
import com.pulsecommerce.analytics.dto.WindowCount;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * Read-only API over the live aggregates. The dashboard polls these every 2s.
 * When the stream is still warming up, the global handler turns the resulting
 * {@link StoreNotReadyException} into a 503 with a Retry-After hint.
 */
@RestController
@RequestMapping("/api/v1/analytics")
public class AnalyticsController {

    private final AnalyticsQueryService query;

    public AnalyticsController(AnalyticsQueryService query) {
        this.query = query;
    }

    /** Per-window page views for one user. */
    @GetMapping("/users/{userId}/pageviews")
    public List<WindowCount> userPageViews(
            @PathVariable String userId,
            @RequestParam(defaultValue = "30") int minutes) {
        return query.userPageViews(userId, minutes);
    }

    /** Top trending products by interaction count. */
    @GetMapping("/trending")
    public List<ProductCount> trending(
            @RequestParam(defaultValue = "30") int minutes,
            @RequestParam(defaultValue = "10") int top) {
        return query.trendingProducts(minutes, top);
    }

    /** Site-wide traffic per window. */
    @GetMapping("/traffic")
    public List<WindowCount> traffic(
            @RequestParam(defaultValue = "30") int minutes) {
        return query.traffic(minutes);
    }
}
