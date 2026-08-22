/**
 * User service — handles user creation, lookup, and password verification.
 * 
 * Passwords are hashed with bcrypt (cost factor 12).
 * Avatar colors are assigned from a curated palette on signup.
 */

import bcrypt from 'bcrypt';
import { getPool } from '../db.js';

const BCRYPT_ROUNDS = 12;

/** Curated palette for user avatar colors — vibrant, high-contrast on dark backgrounds. */
const AVATAR_COLORS = [
  '#5b8def', '#ef5b5b', '#5bef8d', '#efcf5b', '#c45bef',
  '#5befd4', '#ef8d5b', '#8d5bef', '#5bef5b', '#ef5bd4',
];

export interface User {
  id: string;
  email: string;
  displayName: string;
  avatarColor: string;
  createdAt: Date;
}

export interface CreateUserInput {
  email: string;
  displayName: string;
  password: string;
}

export class UserService {
  async create(input: CreateUserInput): Promise<User> {
    const pool = getPool();
    const passwordHash = await bcrypt.hash(input.password, BCRYPT_ROUNDS);
    const avatarColor = AVATAR_COLORS[Math.floor(Math.random() * AVATAR_COLORS.length)];

    const result = await pool.query(
      `INSERT INTO users (email, display_name, avatar_color, password_hash)
       VALUES ($1, $2, $3, $4)
       RETURNING id, email, display_name AS "displayName", avatar_color AS "avatarColor", created_at AS "createdAt"`,
      [input.email, input.displayName, avatarColor, passwordHash],
    );

    return result.rows[0] as User;
  }

  async findByEmail(email: string): Promise<(User & { passwordHash: string }) | null> {
    const pool = getPool();
    const result = await pool.query(
      `SELECT id, email, display_name AS "displayName", avatar_color AS "avatarColor",
              password_hash AS "passwordHash", created_at AS "createdAt"
       FROM users WHERE email = $1`,
      [email],
    );

    return (result.rows[0] as (User & { passwordHash: string })) ?? null;
  }

  async findById(id: string): Promise<User | null> {
    const pool = getPool();
    const result = await pool.query(
      `SELECT id, email, display_name AS "displayName", avatar_color AS "avatarColor",
              created_at AS "createdAt"
       FROM users WHERE id = $1`,
      [id],
    );

    return (result.rows[0] as User) ?? null;
  }

  async verifyPassword(plaintext: string, hash: string): Promise<boolean> {
    return bcrypt.compare(plaintext, hash);
  }
}
