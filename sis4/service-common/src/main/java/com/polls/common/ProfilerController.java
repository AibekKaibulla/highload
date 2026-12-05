package com.polls.common;

import com.polls.api.diag.Profiler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/** GET /admin/profile?seconds=30 on the internal port: JFR summary of this pod (see Profiler). */
@RestController
public class ProfilerController {
    @GetMapping("/admin/profile")
    public Map<String, Object> profile(@RequestParam(defaultValue = "30") int seconds,
                                       @RequestParam(defaultValue = "15") int top) throws Exception {
        return Profiler.profile(seconds, top);
    }
}
