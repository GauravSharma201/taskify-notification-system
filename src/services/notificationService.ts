import { DomainEvent } from '../domain/events/domainEvents';
import fs from 'fs';
import path from 'path';
import handlebars from 'handlebars';
import eventBus from '../infrastructure/eventBus';
import { RoutingKeys } from '../infrastructure/rabbitMQ/routingKeys';
import logger from '../utils/logger';
import {
  NonRetriableNotificationError,
  RetriableNotificationError
} from '../errors/notificationError';

class NotificationService {
  private static templateCache = new Map();

  private static async fetchEmailTemplate(filename: string) {
    if (this.templateCache.has(filename))
      return this.templateCache.get(filename);
    const filePath = path.join(__dirname, `../templates/${filename}`);
    try {
      const source = await fs.promises.readFile(filePath, 'utf8');
      const template = handlebars.compile(source);
      this.templateCache.set(filename, template);
      return template;
    } catch (error) {
      const err = error instanceof Error ? error.message : error;
      logger.error('error reading email template file.', err);
      throw new NonRetriableNotificationError(
        `error reading email template file: ${err}`
      );
    }
  }

  /**
   * Publishes a rendered email to the delivery exchange for the email worker.
   * `expiresAt` (ISO) makes the worker drop the message once that time passes.
   */
  private static async publishEmail(
    eventId: string,
    mailOptions: { to: string; subject: string; html: string },
    expiresAt?: string
  ) {
    try {
      logger.info('publishing the email to delivery exchange', { eventId });
      await eventBus.notificationDeliveryPub.publish({
        eventId,
        type: 'email',
        payload: mailOptions,
        routingKey: RoutingKeys.emailNotifDeliveryRoute,
        timestamp: new Date(),
        ...(expiresAt ? { expiresAt } : {})
      });
    } catch (error) {
      logger.error('error publishing email for delivery', {
        eventId,
        error: error instanceof Error ? error.message : error
      });
      throw new RetriableNotificationError(
        'Error publishing the mesasge for delivery'
      );
    }
  }

  static async userCreated(parsedMessage: DomainEvent) {
    // select template for user created.
    // push to the email notification.
    logger.info('fetching email template, for user creation ==>');
    const template = await this.fetchEmailTemplate(
      'user.account.creation.template.hbs'
    );

    const { name, email, verificationLink } =
      parsedMessage?.payload?.data ?? {};
    if (!email || !verificationLink) {
      logger.error(
        'invalid payload, missing details like: email or verification link'
      );
      throw new NonRetriableNotificationError(
        'Invalid DomainEvent payload: missing email'
      );
    }
    const replacements = {
      firstName: name || 'User',
      appName: process.env['APP_NAME'] || 'Taskify',
      verificationLink: verificationLink,
      year: new Date().getFullYear()
    };

    logger.info('filling data in the email template');
    const html = template(replacements);

    const mailOptions = {
      to: email,
      subject: 'Welcome to MyApp – Verify Your Email',
      html: html
    };

    await this.publishEmail(parsedMessage.eventId, mailOptions);
  }

  static async forgotPassword(parsedMessage: DomainEvent) {
    const eventId = parsedMessage?.eventId;
    // Never log the payload here: it holds a live password-reset link.
    const { name, email, resetLink, expiresAt, expiresInMinutes } =
      parsedMessage?.payload?.data ?? {};

    if (!email || !resetLink || !expiresAt) {
      logger.error(
        'invalid forgot-password payload, missing email, resetLink or expiresAt',
        { eventId }
      );
      throw new NonRetriableNotificationError(
        'Invalid DomainEvent payload: missing email, resetLink or expiresAt'
      );
    }

    const expiresAtMs = Date.parse(expiresAt);
    if (Number.isNaN(expiresAtMs)) {
      logger.error('invalid forgot-password payload, bad expiresAt', {
        eventId
      });
      throw new NonRetriableNotificationError(
        'Invalid DomainEvent payload: expiresAt is not a valid date'
      );
    }
    if (expiresAtMs <= Date.now()) {
      // The link no longer works, so an email would only confuse the user.
      logger.warn('reset link already expired, skipping email', { eventId });
      return;
    }

    logger.info('fetching email template, for password reset', { eventId });
    const template = await this.fetchEmailTemplate(
      'user.password.reset.template.hbs'
    );

    const appName = process.env['APP_NAME'] || 'Taskify';
    const html = template({
      firstName: name || 'User',
      appName,
      resetLink,
      expiresInMinutes: expiresInMinutes ?? 30,
      year: new Date().getFullYear()
    });

    await this.publishEmail(
      eventId,
      { to: email, subject: `Reset your ${appName} password`, html },
      expiresAt
    );
  }
}

export default NotificationService;
