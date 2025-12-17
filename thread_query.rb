# Этот код позволяет возвращать (часть) дерева комментариев. Он адаптирован для листания комментариев вверх и вниз.
# У нас есть нюанс: мы треды показываем в хронологическом порядке, а комментарии в обратном.
# Поэтому пришлось помучаться для того, чтобы добиться для каждого случая правильного порядка,
# Сохраняя при этом предсказуемую сложность алгоритма и число запросов.

# frozen_string_literal: true

class ThreadQuery
  attr_reader :comments, :comments_left, :comments_prev, :comment_first, :comment_last

  def initialize(source, backward: false)
    @source = source
    @backward = backward
    @from_id =
      if @source.is_a?(Post)
        0
      elsif @source.is_a?(Comment) && @source.pinned?
        # TODO: This is a hack to get the first unpinned thread (e.g. AI comment).
        # Unfortunately, even if there is more than one pinned thread,
        # only this one will be shown. I can't find a better solution for now.
        # Perhaps, we should allow only one pinned thread per post?

        # First unpinned comment of the thread
        @source.post_parent.comments
               .published_or_current_profile
               .where(pinned_at: nil)
               .order(seq_id: :asc)
               .pick(:id) || @source.id
      else
        source.id
      end
    @is_comment = @source.is_a?(Comment) && @source.subcomment?
  end

  def call
    direction = @is_comment
    direction = !direction if @backward
    # Optimization: use joins for profile (needed in WHERE), preload for others to avoid huge LEFT JOINS
    # Preload metadata with reposted_post to avoid N+1 for repost metadata
    @query = Comment.joins(:profile).preload(:externals, { metadata_items: { metadata: :reposted_post } }, thread_children: %i[profile externals]).published_or_current_profile
    @query = @query.kept.where(profile: { discarded_at: nil }) unless @is_comment
    @query =
      @query
      .where(build_relation)
      .where(order_query)
      .order(
        pinned_at: :asc,
        seq_id: direction ? :asc : :desc
      )

    if order_query.present?
      @query = @query
               .where(pinned_at: nil)
               .reorder(seq_id: direction ? :asc : :desc)
    end

    @comments = @query.limit(x.posts_per_page)
    @comments = @backward ? @comments.to_a.reverse : @comments.to_a

    @comment_first = @comments.first&.id
    @comment_last = @comments.last&.id

    if @comments.empty?
      @comments_prev = 0
      @comments_left = 0
    else
      @comments_prev =
        if @backward
          @query.where(
            Comment.arel_table[:id].public_send(@is_comment ? :lt : :gt, @comment_first)
          ).order(
            pinned_at: :asc
          ).count
        else
          0
        end

      @comments_left =
        if @backward
          0
        else
          @query.where(
            Comment.arel_table[:id].public_send(@is_comment ? :gt : :lt, @comment_last)
          ).where(pinned_at: nil).count
        end
    end

    add_pinned_comments

    @comments
  end

  private

  def add_pinned_comments
    return unless !@is_comment && @from_id.positive? && @backward && @comments_prev.zero?

    # Optimization: preload associations to avoid N+1 queries
    pinned = Comment.kept
                    .published_or_current_profile
                    .where(build_relation)
                    .unscope(where: :pinned_at)
                    .where.not(pinned_at: nil)
                    .preload(
                      :profile,
                      :externals,
                      { metadata_items: { metadata: :reposted_post } },
                      thread_children: %i[profile externals]
                    )
    @comments = pinned.to_a + @comments
    @comment_first = @comments.first&.id
  end

  def build_relation
    if @source.is_a?(Post)
      # Thread comments under the post
      # http://localhost:3000/posts/1/comments
      { parent: @source, discarded_at: nil }
    elsif @source.thread_starter?
      # Thread comments starting from the parent comment
      # http://localhost:3000/posts/1/comments?from_id=2
      { parent: @source.parent }
    elsif @source.subcomment?
      # Subthread comments under the parent comment
      # http://localhost:3000/posts/1/comments?from_id=3
      { thread_parent_id: @source.thread_parent_id }
    end
  end

  def order_query
    return unless @from_id.positive?

    condition_dir = @is_comment
    condition_dir = !condition_dir if @backward
    condition = condition_dir ? :gt : :lt
    Comment.arel_table[:id].public_send(condition, @from_id)
  end
end
