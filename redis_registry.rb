# Задачей был мониторинг онлайн статусов пользователей без вовлечения фронтенда.
# Я исходил из гипотезы, что инициация и финализация соединений это уже достаточные метрики.
# Важный момент: это решение позволяет коммуницировать из Сайдкика, что было основной целью!

# В приложении активность считается по следующим принципам:
# 1. Каждый пользователь может иметь сколько угодно сессий, поэтому мы должны иметь быстрый доступ
# к коллекции `пользователь -> сессии`.
# 2. Когда пользователь заходит в пост, он автоматически подписывается на комнату этого поста.
# Таким образом мы показываем обновления комментариев в реальном времени, а также сколько ещё людей читает этот пост.
# 3. Мы не можем полагаться на корректное закрытие сокета.

# Что было сделано:
# 1. Раз уж нам приходится возиться с ассоциациями, я сразу подумал об индексе.
# 2. Чтобы обеспечить независимость решения и борьбы с осиротевшими соединениями, был использован TTL
# и добавлен механизм очистки.
# 3. Ленивая очистка позволяет избежать лишних запросов.
# 4. Хак с LUA был получен из подсказки, магия в том, что он позволил избежать
# потенциального race condition между scard и srem.
# 5. Делалось всё для AnyCable, но получилось независимым от конкретного провайдера соединений.
# 6. Кэш каунтер для комнаты позволил избежать лишних запросов.

# Что можно улучшить:
# 1. Синглтон соединение стоит заменить на пул.
# 2. У нас нет полного покрытия TTL для всех ключей. В итоге мы
# полагаемся на очистку, но всегда есть шанс блоата осиротевшими ключами.
# 3. N+1 в очистке. Надо переписать на batch-очистку с EXISTS.
# 4. Присутствует дублирование кода, стоило бы добавить абстракций.

# В итоге это решение сейчас успешно решает поставленные задачи,
# а его минусы в рамках их не принципиальны.
# Но хотелось бы попробовать развить при возможности.

# frozen_string_literal: true

# Registry for tracking WebSocket connections (AnyCable/ActionCable agnostic).
# Stores connection-level presence in Redis with TTL and provides helpers
# for cleanup and querying online profiles.
#
# - add_connection(profile_id:, connection_id:, session_id:, metadata: {}, ttl: nil)
# - remove_connection(connection_id:, profile_id: nil, session_id: nil)
# - refresh_connection_ttl(connection_id, ttl: nil)
# - connection_exists?(connection_id)
# - connection_info(connection_id)
# - profile_connections(profile_id)
# - online_profiles
# - profile_online?(profile_id)
# - profiles_online_map(profile_ids)
# - session_connections(session_id)
# - online_sessions
# - session_online?(session_id)
# - sessions_online_map(session_ids)
# - readers_for_post(post)
# - add_profile_to_comment_room(post_id:, profile_id:)
# - remove_profile_from_comment_room(post_id:, profile_id:)
# - cleanup_stale_connections!
#
# Requirements:
# - ENV["REDIS_URL"] should point to the presence Redis (or fallback is used)

require "json"
require "redis"

class RedisRegistry
  DEFAULT_TTL_SECONDS = 5.minutes.to_i
  REDIS_TIMEOUT = 5
  KEY_PROFILES = "presence:profiles"
  KEY_SESSIONS = "presence:sessions"

  # Lua script: atomically remove from index if connections set is empty
  # KEYS[1] = connections_key, KEYS[2] = index_key, ARGV[1] = entity_id
  LUA_CLEANUP_IF_EMPTY = <<~LUA
    if redis.call('scard', KEYS[1]) == 0 then
      redis.call('srem', KEYS[2], ARGV[1])
      return 1
    end
    return 0
  LUA

  # Lua script: set TTL on room set if it becomes empty after srem
  # KEYS[1] = room_profiles_key, ARGV[1] = profile_id, ARGV[2] = ttl_seconds
  LUA_CLEANUP_ROOM_IF_EMPTY = <<~LUA
    redis.call('srem', KEYS[1], ARGV[1])
    if redis.call('scard', KEYS[1]) == 0 then
      redis.call('expire', KEYS[1], ARGV[2])
      return 1
    end
    return 0
  LUA

  # Lua script: set TTL on room set if empty (used after batch cleanup)
  # KEYS[1] = room_profiles_key, ARGV[1] = ttl_seconds
  LUA_EXPIRE_IF_EMPTY = <<~LUA
    if redis.call('scard', KEYS[1]) == 0 then
      redis.call('expire', KEYS[1], ARGV[1])
      return 1
    end
    return 0
  LUA

  class << self
    # Register a new connection for profile with optional metadata.
    # Uses TTL to make presence self-healing after restarts.
    def add_connection(profile_id:, connection_id:, session_id:, metadata: {}, ttl: nil)
      ttl_seconds = (ttl || DEFAULT_TTL_SECONDS).to_i

      redis.multi do |tx|
        tx.sadd(profile_connections_key(profile_id), connection_id)
        tx.sadd(KEY_PROFILES, profile_id)
        tx.sadd(session_connections_key(session_id), connection_id)
        tx.sadd(KEY_SESSIONS, session_id)
        tx.hmset(
          connection_key(connection_id),
          "profile_id",
          profile_id,
          "session_id",
          session_id,
          "metadata",
          metadata.to_json,
          "connected_at",
          Time.now.to_i
        )
        tx.expire(connection_key(connection_id), ttl_seconds) if ttl_seconds.positive?
      end
      true
    end

    # Remove a connection from registry by connection id only.
    # profile_id/session_id are optional hints; when omitted we resolve them from the connection hash.
    def remove_connection(connection_id:, profile_id: nil, session_id: nil)
      info = connection_info(connection_id)
      pid = profile_id || to_id(info["profile_id"]) if info.present?
      sid = session_id || info["session_id"] if info.present?

      if pid
        redis.srem(profile_connections_key(pid), connection_id)
        cleanup_index_if_empty!(profile_connections_key(pid), KEY_PROFILES, pid)
      end

      if sid
        redis.srem(session_connections_key(sid), connection_id)
        cleanup_index_if_empty!(session_connections_key(sid), KEY_SESSIONS, sid)
      end

      # Clean comment rooms joined by this connection (fallback if unsubscribed wasn't called)
      if pid
        rooms = []
        sscan_each(comment_conn_rooms_key(connection_id)) { |rk| rooms << rk }
        rooms.each do |room_key|
          post_id = room_key.to_s.split(":").last
          remove_profile_from_comment_room(post_id: post_id, profile_id: pid)
        end
      end
      redis.del(comment_conn_rooms_key(connection_id))

      redis.del(connection_key(connection_id))
      true
    end

    # Refresh TTL for an active connection.
    def refresh_connection_ttl(connection_id, ttl: nil)
      ttl_seconds = (ttl || DEFAULT_TTL_SECONDS).to_i
      return false unless ttl_seconds.positive?

      redis.expire(connection_key(connection_id), ttl_seconds)
    end

    # Returns true if connection key currently exists.
    def connection_exists?(connection_id)
      redis.exists?(connection_key(connection_id))
    end

    # Returns stored connection info hash (string keys) or {} if missing.
    def connection_info(connection_id)
      redis.hgetall(connection_key(connection_id)) || {}
    end

    # Returns array of connection ids for given profile.
    def profile_connections(profile_id)
      redis.smembers(profile_connections_key(profile_id))
    end

    # Returns array of online profile ids with lazy cleanup of stale entries.
    def online_profiles
      ids = redis.smembers(KEY_PROFILES).map { |id| to_id(id) }
      present = []
      ids.each do |pid|
        present << pid if ensure_profile_online_consistent!(pid)
      end
      present
    end

    # Fast index check for a single profile with lazy consistency check
    def profile_online?(profile_id)
      return false unless redis.sismember(KEY_PROFILES, profile_id)

      ensure_profile_online_consistent!(profile_id)
    end

    # Batch check for profiles with lazy cleanup: returns { id => true/false }
    # Optimized for batch requests with 3 Redis round-trips regardless of profile count
    def profiles_online_map(profile_ids)
      return {} if profile_ids.blank?

      ids = profile_ids.map { |id| to_id(id) }

      # Step 1: Check which profiles are in the index
      membership_replies =
        redis.pipelined do |pi|
          ids.each { |pid| pi.sismember(KEY_PROFILES, pid) }
        end

      potentially_online = ids.zip(membership_replies).filter_map { |id, member| id if member }

      # Quick return if none are potentially online
      return ids.index_with { false } if potentially_online.empty?

      # Step 2: Get connection sets for potentially online profiles
      conn_replies =
        redis.pipelined do |pi|
          potentially_online.each { |pid| pi.smembers(profile_connections_key(pid)) }
        end

      profile_conns_map = potentially_online.zip(conn_replies).to_h
      all_conn_ids = profile_conns_map.values.flatten
      all_conn_ids.uniq!

      # Step 3: Check existence of all connections in one pipeline
      conn_exists =
        if all_conn_ids.any?
          exists_replies =
            redis.pipelined do |pi|
              all_conn_ids.each { |cid| pi.exists?(connection_key(cid)) }
            end
          all_conn_ids.zip(exists_replies).to_h
        else
          {}
        end

      # Build final results and collect stale data for cleanup
      results = {}
      stale_connections = {}
      stale_profiles = []

      ids.each do |pid|
        if potentially_online.exclude?(pid)
          results[pid] = false
          next
        end

        conn_ids = profile_conns_map[pid] || []
        live_conns, stale_conns = conn_ids.partition { |cid| conn_exists[cid] }

        if live_conns.any?
          results[pid] = true
        else
          results[pid] = false
          stale_profiles << pid
        end
        stale_connections[pid] = stale_conns if stale_conns.any?
      end

      # Cleanup stale data in pipeline (non-blocking)
      cleanup_stale_profile_data!(stale_connections, stale_profiles)

      results
    end

    # Returns array of connection ids for given session.
    def session_connections(session_id)
      redis.smembers(session_connections_key(session_id))
    end

    # Returns array of online session ids with lazy cleanup of stale entries.
    def online_sessions
      ids = redis.smembers(KEY_SESSIONS).map { |id| to_id(id) }
      present = []
      ids.each do |sid|
        present << sid if ensure_session_online_consistent!(sid)
      end
      present
    end

    # Fast index check for a single session with lazy consistency check
    def session_online?(session_id)
      return false unless redis.sismember(KEY_SESSIONS, session_id)

      ensure_session_online_consistent!(session_id)
    end

    # Batch check for sessions with lazy cleanup: returns { id => true/false }
    # Optimized for batch requests with 3 Redis round-trips regardless of session count
    def sessions_online_map(session_ids)
      return {} if session_ids.blank?

      ids = session_ids.map { |id| to_id(id) }

      # Step 1: Check which sessions are in the index
      membership_replies =
        redis.pipelined do |pi|
          ids.each { |sid| pi.sismember(KEY_SESSIONS, sid) }
        end

      potentially_online = ids.zip(membership_replies).filter_map { |id, member| id if member }

      # Quick return if none are potentially online
      return ids.index_with { false } if potentially_online.empty?

      # Step 2: Get connection sets for potentially online sessions
      conn_replies =
        redis.pipelined do |pi|
          potentially_online.each { |sid| pi.smembers(session_connections_key(sid)) }
        end

      session_conns_map = potentially_online.zip(conn_replies).to_h
      all_conn_ids = session_conns_map.values.flatten
      all_conn_ids.uniq!

      # Step 3: Check existence of all connections in one pipeline
      conn_exists =
        if all_conn_ids.any?
          exists_replies =
            redis.pipelined do |pi|
              all_conn_ids.each { |cid| pi.exists?(connection_key(cid)) }
            end
          all_conn_ids.zip(exists_replies).to_h
        else
          {}
        end

      # Build final results and collect stale data for cleanup
      results = {}
      stale_connections = {}
      stale_sessions = []

      ids.each do |sid|
        if potentially_online.exclude?(sid)
          results[sid] = false
          next
        end

        conn_ids = session_conns_map[sid] || []
        live_conns, stale_conns = conn_ids.partition { |cid| conn_exists[cid] }

        if live_conns.any?
          results[sid] = true
        else
          results[sid] = false
          stale_sessions << sid
        end
        stale_connections[sid] = stale_conns if stale_conns.any?
      end

      # Cleanup stale data in pipeline (non-blocking)
      cleanup_stale_session_data!(stale_connections, stale_sessions)

      results
    end

    # Simplified presence per post comment room: counts subscriptions per profile.
    def add_profile_to_comment_room(post_id:, profile_id:, connection_id: nil)
      room = comment_room_key(post_id)
      counter_key = comment_room_profile_counter_key(post_id, profile_id)
      redis.multi do |tx|
        tx.sadd(room_profiles_key(room), profile_id)
        tx.incr(counter_key)
        tx.sadd(comment_conn_rooms_key(connection_id), room) if connection_id
      end
      true
    end

    def remove_profile_from_comment_room(post_id:, profile_id:, connection_id: nil)
      room = comment_room_key(post_id)
      counter_key = comment_room_profile_counter_key(post_id, profile_id)
      redis.srem(comment_conn_rooms_key(connection_id), room) if connection_id
      remaining = redis.decr(counter_key)
      if remaining <= 0
        redis.del(counter_key)
        cleanup_room_if_empty!(room_profiles_key(room), profile_id)
      end
      true
    end

    # Returns array of profile ids currently present in the room (no cleanup).
    def room_profiles(room_key)
      redis.smembers(room_profiles_key(room_key)).map! { |id| to_id(id) }
    end

    # Convenience: readers (profile ids) for a post's comments room with lazy cleanup.
    # Optimized to use pipelines instead of N+1 queries.
    def readers_for_post(post)
      room = comment_room_key(post.id)
      room_key = room_profiles_key(room)
      raw_profiles = redis.smembers(room_key)
      return [] if raw_profiles.empty?

      profile_ids = raw_profiles.map { |pid| to_id(pid) }
      counter_keys = profile_ids.map { |pid| comment_room_profile_counter_key(post.id, pid) }

      # Batch fetch all counters
      counters = redis.mget(*counter_keys).map(&:to_i)

      # Filter by counter > 0
      valid_profiles = []
      stale_by_counter = []
      profile_ids.zip(counters).each do |pid, counter|
        if counter.positive?
          valid_profiles << pid
        else
          stale_by_counter << pid
        end
      end

      # Check online status for valid profiles
      online_map = profiles_online_map(valid_profiles)

      result = []
      stale_by_offline = []
      valid_profiles.each do |pid|
        if online_map[pid]
          result << pid
        else
          stale_by_offline << pid
        end
      end

      # Cleanup stale entries in pipeline
      all_stale = stale_by_counter + stale_by_offline
      if all_stale.any?
        redis.pipelined do |pi|
          all_stale.each do |pid|
            pi.srem(room_key, pid)
            pi.del(comment_room_profile_counter_key(post.id, pid))
          end
        end
        # Set TTL on empty room set to auto-cleanup
        expire_empty_room!(room_key)
      end

      result
    end

    # Sweep stale connections and aggregates that lost their connection keys.
    # Safe to run periodically (e.g., cron/Sidekiq every 30-60s).
    def cleanup_stale_connections!
      # 1) Clean per-profile connections and profiles index
      stale_profiles = []
      sscan_each(KEY_PROFILES) do |profile_id|
        key = profile_connections_key(profile_id)
        stale_conn_ids = []
        sscan_each(key) do |conn_id|
          stale_conn_ids << conn_id unless connection_exists?(conn_id)
        end
        stale_conn_ids.each { |cid| redis.srem(key, cid) }

        stale_profiles << profile_id if redis.scard(key).zero?
      end
      stale_profiles.each { |pid| redis.srem(KEY_PROFILES, pid) }

      # 2) Clean per-session connections and sessions index
      stale_sessions = []
      sscan_each(KEY_SESSIONS) do |session_id|
        key = session_connections_key(session_id)
        stale_conn_ids = []
        sscan_each(key) do |conn_id|
          stale_conn_ids << conn_id unless connection_exists?(conn_id)
        end
        stale_conn_ids.each { |cid| redis.srem(key, cid) }

        stale_sessions << session_id if redis.scard(key).zero?
      end
      stale_sessions.each { |sid| redis.srem(KEY_SESSIONS, sid) }

      true
    end

    private

    def redis
      @redis ||=
        begin
          url = ENV.fetch("REDIS_URL", nil)
          opts = { timeout: REDIS_TIMEOUT, connect_timeout: REDIS_TIMEOUT }
          opts[:url] = url if url
          Redis.new(**opts)
        end
    end

    def cleanup_index_if_empty!(connections_key, index_key, entity_id)
      redis.eval(LUA_CLEANUP_IF_EMPTY, keys: [connections_key, index_key], argv: [entity_id])
    end

    def cleanup_room_if_empty!(room_profiles_key, profile_id)
      redis.eval(LUA_CLEANUP_ROOM_IF_EMPTY, keys: [room_profiles_key], argv: [profile_id, DEFAULT_TTL_SECONDS])
    end

    def expire_empty_room!(room_profiles_key)
      redis.eval(LUA_EXPIRE_IF_EMPTY, keys: [room_profiles_key], argv: [DEFAULT_TTL_SECONDS])
    end

    def connection_key(connection_id)
      "presence:connection:#{connection_id}"
    end

    def profile_connections_key(profile_id)
      "presence:profile:#{profile_id}:connections"
    end

    def session_connections_key(session_id)
      "presence:session:#{session_id}:connections"
    end

    def room_profiles_key(room_key)
      "presence:room:#{room_key}:profiles"
    end

    def comment_room_profile_counter_key(post_id, profile_id)
      "presence:room:comment:#{post_id}:profile:#{profile_id}:count"
    end

    def comment_conn_rooms_key(connection_id)
      "presence:connection:#{connection_id}:comment_rooms"
    end

    def comment_room_key(post_id)
      "comment:#{post_id}"
    end

    # Cleanup stale profile connections and profiles in a single pipeline
    def cleanup_stale_profile_data!(stale_connections, stale_profiles)
      return if stale_connections.empty? && stale_profiles.empty?

      redis.pipelined do |pi|
        stale_connections.each do |pid, conn_ids|
          conn_ids.each { |cid| pi.srem(profile_connections_key(pid), cid) }
        end
        stale_profiles.each { |pid| pi.srem(KEY_PROFILES, pid) }
      end
    end

    # Cleanup stale session connections and sessions in a single pipeline
    def cleanup_stale_session_data!(stale_connections, stale_sessions)
      return if stale_connections.empty? && stale_sessions.empty?

      redis.pipelined do |pi|
        stale_connections.each do |sid, conn_ids|
          conn_ids.each { |cid| pi.srem(session_connections_key(sid), cid) }
        end
        stale_sessions.each { |sid| pi.srem(KEY_SESSIONS, sid) }
      end
    end

    # Iterate Redis set with SSCAN
    def sscan_each(key, count: 200, &block)
      cursor = "0"
      loop do
        cursor, members = redis.sscan(key, cursor, count:)
        members.each(&block)
        break if cursor == "0"
      end
    end

    # There is possibility that value is not an integer, so we need to return it as is.
    # This allows us to use both `1` and `"1"` as profile IDs and also e.g. UUIDs as well.
    def to_id(value)
      Integer(value)
    rescue ArgumentError, TypeError
      value
    end

    def ensure_profile_online_consistent!(profile_id)
      ensure_online_consistent!(profile_id, profile_connections_key(profile_id), KEY_PROFILES)
    end

    def ensure_session_online_consistent!(session_id)
      ensure_online_consistent!(session_id, session_connections_key(session_id), KEY_SESSIONS)
    end

    # Remove stale connection ids from a set; drop entity from index if none left.
    def ensure_online_consistent!(entity_id, connections_key, index_key)
      live = false
      stale = []
      sscan_each(connections_key) do |conn_id|
        if connection_exists?(conn_id)
          live = true
        else
          stale << conn_id
        end
      end
      redis.srem(connections_key, *stale) unless stale.empty?
      redis.srem(index_key, entity_id) unless live
      live
    end
  end
end
