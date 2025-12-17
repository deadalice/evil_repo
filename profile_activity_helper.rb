# Этот модуль отвечает за расчет активности профиля на основе статистики пользователя.
# Он позволяет выводить красивую батареечку, которая показывает активность или то,
# что пользователь прямо сейчас на сайте.
#
# Это не олимпиадный код, просто сделал недавно и мне нравится, что он небольшой, но делает многое.

# frozen_string_literal: true

module ProfileActivityHelper
  extend ActiveSupport::Concern

  # Activity score weights (higher = more valuable)
  SCORE_WEIGHTS = {
    post_recent: 10,   # Post within 7 days
    post_month: 5,     # Post within 30 days
    comment_recent: 5, # Comment within 7 days
    comment_month: 2,  # Comment within 30 days
    vote_recent: 2,    # Vote within 7 days
    voted_recent: 1,   # User was voted (content popularity) within 1 day
    session_recent: 1  # Session within 7 days
  }.freeze

  def calculate_activity
    # First check: is user online right now?
    return "online" if RedisRegistry.profile_online?(id)

    # Calculate activity based on stats
    calculate_activity_score_only
  end

  # Calculate activity without checking online status (for batch processing)
  def calculate_activity_score_only
    # Calculate activity score based on user actions
    score = calculate_activity_score

    # Map score to activity level
    case score
    when 15..   then "level_3" # 15+ points - Very active
    when 10..14 then "level_2" # 10-14 points - Active
    when 5..9   then "level_1" # 5-9 points - Moderate
    when 1..4   then "level_0" # 1-4 points - Low
    else "idle"                # 0 points - Inactive
    end
  end

  private

  def calculate_activity_score
    score = 0
    stats = self.stats

    # Posts = highest value activity
    if stats.last_post_at
      if stats.last_post_at >= 7.days.ago
        score += SCORE_WEIGHTS[:post_recent] + SCORE_WEIGHTS[:post_month]
      elsif stats.last_post_at >= 30.days.ago
        score += SCORE_WEIGHTS[:post_month]
      end
    end

    # Comments = medium value activity
    if stats.last_comment_at
      if stats.last_comment_at >= 7.days.ago
        score += SCORE_WEIGHTS[:comment_recent] + SCORE_WEIGHTS[:comment_month]
      elsif stats.last_comment_at >= 30.days.ago
        score += SCORE_WEIGHTS[:comment_month]
      end
    end

    # Votes = low value activity (only recent voting counts)
    score += SCORE_WEIGHTS[:vote_recent] if stats.last_vote_at && stats.last_vote_at >= 7.days.ago

    # Being voted (content popularity)
    score += SCORE_WEIGHTS[:voted_recent] if stats.last_voted_at && stats.last_voted_at >= 1.day.ago

    # Sessions = just presence
    score += SCORE_WEIGHTS[:session_recent] if stats.last_session_at && stats.last_session_at >= 7.days.ago

    score
  end
end
