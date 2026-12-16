{% macro publish_doccla_cohort() %}
    {# All release checks must pass in the build that produced the cohort. #}
    {% if execute and flags.WHICH == 'build' %}
        {% set built = [] %}
        {% set required = [
            'test.wnl_analytics.doccla_enrolment_entries_preserved',
            'test.wnl_analytics.myria_doccla_cohort_integrity',
            'test.wnl_analytics.myria_doccla_share_schema',
            'test.wnl_analytics.myria_doccla_sensitive_codes'
        ] %}
        {% set failed = [] %}
        {% for result in results %}
            {% if result.status in ['fail', 'error', 'runtime error'] %}
                {% do failed.append(result.node.unique_id) %}
            {% elif result.node.unique_id == 'model.wnl_analytics.myria_doccla_share_cohort' and result.status == 'success' %}
                {% do built.append(result.node.unique_id) %}
            {% elif result.node.unique_id in required and result.status == 'pass' %}
                {% do required.remove(result.node.unique_id) %}
            {% endif %}
        {% endfor %}
        {% if built and not required and not failed %}
            {% if target.name in ['prod', 'snowflake-prod'] %}
                call ACCOUNT_ADMIN.OUTBOUND_SHARING.PUBLISH_DOCCLA_COHORT('{{ invocation_id }}')
            {% else %}
                {{ log('Doccla cohort passed. Publication is disabled on ' ~ target.name, info=true) }}
            {% endif %}
        {% elif built %}
            {{ log('Doccla release skipped. Check build failures and missing or failed tests: ' ~ required | join(', '), info=true) }}
        {% endif %}
    {% endif %}
{% endmacro %}
