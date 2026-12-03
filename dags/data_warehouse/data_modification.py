import logging

logger = logging.getLogger(__name__)

TABLE = "yt_api"


def insert_rows(cur, conn, schema, row):
    try:
        if schema == "staging":
            video_id = "video_id"   # JSON key, used only for logging

            cur.execute(
                f"""
                INSERT INTO {schema}.{TABLE}
                    (video_id, video_title, upload_date, duration,
                     video_views, likes_count, comments_count)
                VALUES
                    (%(video_id)s, %(title)s, %(published_at)s, %(duration)s,
                     %(views)s, %(likes)s, %(comments)s);
                """,
                row,
            )
        else:
            video_id = "video_id"   # staging column name

            cur.execute(
                f"""
                INSERT INTO {schema}.{TABLE}
                    (video_id, video_title, upload_date, duration, video_type,
                     video_views, likes_count, comments_count)
                VALUES
                    (%(video_id)s, %(video_title)s, %(upload_date)s, %(duration)s, %(video_type)s,
                     %(video_views)s, %(likes_count)s, %(comments_count)s);
                """,
                row,
            )

        conn.commit()
        logger.info("Inserted row with video_id: %s", row[video_id])

    except Exception as e:
        conn.rollback()
        logger.error("Error inserting row with video_id: %s", row.get(video_id))
        raise e


def update_rows(cur, conn, schema, row):
    try:
        if schema == "staging":
            video_id = "video_id"
            upload_date = "published_at"
            video_title = "title"
            video_views = "views"
            likes_count = "likes"
            comments_count = "comments"
        else:
            video_id = "video_id"
            upload_date = "upload_date"
            video_title = "video_title"
            video_views = "video_views"
            likes_count = "likes_count"
            comments_count = "comments_count"

        cur.execute(
            f"""
            UPDATE {schema}.{TABLE}
            SET video_title    = %({video_title})s,
                video_views    = %({video_views})s,
                likes_count    = %({likes_count})s,
                comments_count = %({comments_count})s
            WHERE video_id = %({video_id})s
              AND upload_date = %({upload_date})s;
            """,
            row,
        )

        conn.commit()
        logger.info("Updated row with video_id: %s", row[video_id])

    except Exception as e:
        conn.rollback()
        logger.error("Error updating row with video_id: %s", row.get(video_id))
        raise e


def delete_rows(cur, conn, schema, ids_to_delete):
    try:
        ids_to_delete = f"""({', '.join(f"'{vid}'" for vid in ids_to_delete)})"""

        cur.execute(
            f"""
            DELETE FROM {schema}.{TABLE}
            WHERE video_id IN {ids_to_delete};
            """
        )

        conn.commit()
        logger.info("Deleted rows with video_ids: %s", ids_to_delete)

    except Exception as e:
        conn.rollback()
        logger.error("Error deleting rows with video_ids: %s", ids_to_delete)
        raise e