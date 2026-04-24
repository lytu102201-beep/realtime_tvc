module.exports = function defaultdict(defaultFactory) {
    return new Proxy({}, {
        get(target, key) {
            if (!(key in target)) {
                target[key] = defaultFactory();
            }
            return target[key];
        }
    });
};