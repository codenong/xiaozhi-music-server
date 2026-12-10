export default {
    async fetch(request, env) {
        const url = new URL(request.url);

        // 非 /api/ 的请求交给静态资源（index.html）
        if (!url.pathname.startsWith("/api/")) {
            return env.ASSETS.fetch(request);
        }

        const target = new URL(url.pathname + url.search, env.ORIGIN);
        const headers = new Headers(request.headers);
        headers.set("x-origin-token", env.X_TOKEN);

        return fetch(new Request(target, {
            method: request.method,
            headers,
            body: request.body,
            redirect: "manual",
        }));
    },
};
