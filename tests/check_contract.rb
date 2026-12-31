# frozen_string_literal: true

# Compare the public HTTP surface without starting a recorder or running JS.
require 'json'
require 'set'
require 'yaml'

METHODS = %w[get post put patch delete head options trace].freeze

def read(path)
  File.read(File.expand_path("../#{path}", __dir__), encoding: 'UTF-8')
end

def check_yaml(source)
  # safe_load alone would silently keep just the last duplicate mapping key.
  stream = Psych.parse_stream(source)
  abort 'Expected one OpenAPI document' unless stream.children.size == 1
  refs = []
  stream.each do |node|
    next unless node.mapping?

    seen = {}
    node.children.each_slice(2) do |key, value|
      abort 'Expected scalar OpenAPI keys' unless key.scalar?
      name = key.value
      line = key.start_line + 1
      abort "Duplicate OpenAPI key #{name.inspect} on lines #{seen[name]} and #{line}" if seen.key?(name)
      seen[name] = line
      next unless name == '$ref'

      abort "Expected a local reference on line #{line}" unless value.scalar? && value.value.start_with?('#/')
      refs << [value.value, line]
    end
  end
  spec = YAML.safe_load(source)
  refs.each do |pointer, line|
    target = spec
    pointer.delete_prefix('#/').split('/', -1).each do |token|
      key = token.gsub('~1', '/').gsub('~0', '~')
      key = key.to_i if target.is_a?(Array) && key.match?(/\A(?:0|[1-9]\d*)\z/)
      target = target.fetch(key)
    end
  rescue KeyError, IndexError, TypeError, NoMethodError
    abort "Unresolved OpenAPI reference #{pointer} on line #{line}"
  end
  puts "Verified #{refs.size} local references across #{spec.fetch('paths').size} paths."
  spec
end

def operation(method, path)
  # Placeholder names vary between the Rust handlers and dashboard controls.
  "#{method.upcase} #{path.gsub(/\{[^\/{}]+\}/, '{}')}"
end

def router_operations
  router = read('src/api.rs')[/^pub fn router\b.*?^}/m] or abort 'Cannot find the Axum router'
  nested, prefix, root = router.split(/\.nest\(\s*"([^"]+)",\s*protected\s*\)/, 2)
  abort 'Cannot find the protected API prefix' unless root
  routes = Set.new
  rejected = Set.new
  [[nested, prefix], [root, '']].each do |code, base|
    code.split(/\.route\(\s*"/).drop(1).each do |route|
      path, handlers = route.split(/"\s*,\s*/, 2)
      next if handlers.start_with?('asset!')

      # Axum permits several chained methods on one path.
      methods = handlers.scan(/(?:\A|\.)\s*(#{METHODS.join('|')})\s*\(/).flatten
      abort "Cannot read Axum methods for #{path}" if methods.empty?
      methods.each do |method|
        pair = operation(method, base + path)
        abort "Duplicate route #{pair}" unless routes.add?(pair)
        rejected << pair if method == 'head' && handlers.match?(/\bhead\(\s*trades::no_head\s*\)/)
      end
    end
  end
  [routes, rejected]
end

def guide_operations
  base = read('web/app.js')[/const api\s*=\s*"([^"]+)"/, 1] or abort 'Cannot find dashboard API prefix'
  groups = read('web/api.js')[/const groups\s*=\s*(\[.*?\]);/m, 1] or abort 'Cannot find API guide groups'
  # The guide is a literal array with optional trailing commas. Pause and
  # forget share a DELETE route and differ only by the query string.
  entries = JSON.parse(groups.gsub(/,\s*(?=\])/, '')).flat_map(&:last)
  keys = Set.new
  entries.map do |key, method, _, relative|
    abort "Duplicate API guide key #{key}" unless keys.add?(key)
    path = relative.split('?', 2).first
    operation(method, path == '/healthz' ? path : base + path)
  end.to_set
end

def compare(name, expected, actual)
  errors = (expected - actual).sort.map { |pair| "#{name} missing #{pair}" }
  errors.concat((actual - expected).sort.map { |pair| "#{name} has unexpected #{pair}" })
  abort errors.join("\n") unless errors.empty?
end

spec = check_yaml(read('docs/openapi.yaml'))
schemas = spec.fetch('components').fetch('schemas')
status = schemas.fetch('Status').fetch('allOf').find { |part| part.key?('properties') }
queue = schemas.fetch('SharedSocketQueue')
unless status.fetch('required').include?('shared_socket_queue') &&
       status.dig('properties', 'shared_socket_queue', '$ref') == '#/components/schemas/SharedSocketQueue'
  abort 'Status must expose the shared WebSocket queue'
end
fields = %w[used_bytes limit_bytes rejected_payloads full_readers].to_set
compare('Shared queue fields', fields, queue.fetch('required').to_set)
compare('Shared queue properties', fields, queue.fetch('properties').keys.to_set)
abort 'Incorrect shared queue budget' unless queue.dig('properties', 'limit_bytes', 'const') == (8 << 20)

quality = spec.fetch('paths').fetch('/api/v1/history/series/{key}/quality')
%w[get post].each do |method|
  operation = quality.fetch(method)
  ref = operation.dig('responses', '200', 'content', 'application/json', 'schema', '$ref')
  abort 'Both quality operations must return the saved report' unless ref == '#/components/schemas/HistoryQualityReport'
  abort 'Quality requests take only a path key' if operation.key?('requestBody')
end
summary = '#/components/schemas/HistoryQualitySummary'
series = schemas.fetch('SavedHistorySeries')
report = schemas.fetch('HistoryQualityReport')
unless series.fetch('required').include?('quality') &&
       series.dig('properties', 'quality', '$ref') == summary &&
       report.fetch('allOf').any? { |part| part['$ref'] == summary }
  abort 'Saved exports and quality reports must share the same summary'
end

positive = schemas.fetch('PositiveTradeAmount')
pattern = Regexp.new(positive.fetch('pattern'))
%w[1 01 1.00 0.00000001 000.0100].each do |value|
  abort "Positive trade amount rejected: #{value}" unless pattern.match?(value)
end
%w[0 000 0.000 00.0 -1 1. .1 1e-8].each do |value|
  abort "Invalid trade amount accepted: #{value}" if pattern.match?(value)
end
%w[price quantity].each do |field|
  ref = schemas.fetch('TradeFields').fetch('properties').fetch(field).fetch('$ref')
  abort "Trade #{field} must be positive" unless ref == '#/components/schemas/PositiveTradeAmount'
end

documented = Set.new
disabled = Set.new
spec.fetch('paths').each do |path, item|
  (item.keys & METHODS).each do |method|
    pair = operation(method, path)
    abort "Duplicate OpenAPI operation #{pair}" unless documented.add?(pair)
    # Explicit HEAD handlers for streaming routes always return 405.
    disabled << pair if method == 'head' && item[method].fetch('responses').key?('405')
  end
end
routes, rejected = router_operations
compare('OpenAPI', routes, documented)
compare('OpenAPI rejected methods', rejected, disabled)
compare('Dashboard API guide', routes - rejected, guide_operations)
puts "Verified #{routes.size - rejected.size} supported operations and #{rejected.size} rejected HEAD handlers."
